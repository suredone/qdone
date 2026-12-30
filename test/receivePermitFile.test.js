import { stripVTControlCharacters } from 'node:util'
import { jest } from '@jest/globals'
import { mkdtempSync, rmSync, writeFileSync, readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { filePermit } from '../src/receivePermitFile.js'
import { worker } from '../src/cli.js'
import { setSQSClient } from '../src/sqs.js'

describe('local worker permits', () => {
  let dir, path, logs, before
  const signals = ['SIGINT', 'SIGTERM']
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'qdone-permit-'))
    path = join(dir, 'permit')
    before = signals.map(signal => process.listeners(signal))
    logs = jest.spyOn(console, 'error').mockImplementation(() => {})
  })
  afterEach(() => {
    for (const [i, signal] of signals.entries()) {
      for (const fn of process.listeners(signal)) {
        if (!before[i].includes(fn)) process.removeListener(signal, fn)
      }
    }
    jest.restoreAllMocks()
    rmSync(dir, { recursive: true, force: true })
  })

  function announcement () {
    return JSON.parse(logs.mock.calls[logs.mock.calls.length - 1][0])
  }

  function grant (workerId, sequence, accepting = true, expiresAt = Date.now() + 60000) {
    writeFileSync(path, JSON.stringify({ workerId, sequence, accepting, expiresAt }))
  }

  it('requires a current sequence and a fresh identity on restart', () => {
    const old = filePermit(path)
    const { workerId } = announcement()
    expect(old()).toBe(false)
    writeFileSync(path, '{')
    expect(old()).toBe(false)
    grant(workerId, 1)
    expect(old()).toBe(true)
    expect(old()).toBe(true)
    grant(workerId, 2, false)
    expect(old()).toBe(false)
    grant(workerId, 1)
    expect(old()).toBe(false)
    grant(workerId, 2)
    expect(old()).toBe(false)
    grant(workerId, 3)
    expect(old()).toBe(true)
    const replacement = filePermit(path)
    expect(replacement()).toBe(false)
    const fresh = announcement().workerId
    expect(fresh).not.toBe(workerId)
    grant(fresh, 1)
    expect(old()).toBe(false)
    expect(replacement()).toBe(true)
    grant(workerId, 4)
    expect(old()).toBe(false)
  })

  it('refuses invalid data, permission extensions without a new sequence and clock rollback', () => {
    const check = filePermit(path)
    const { workerId } = announcement()
    const now = Date.now()
    grant(workerId, -1)
    expect(check()).toBe(false)
    grant(workerId, 0, 'true')
    expect(check()).toBe(false)
    grant(workerId, 1, true, now + 30000)
    expect(check()).toBe(true)
    grant(workerId, 1, true, now + 40000)
    expect(check()).toBe(false)
    grant(workerId, 2, true, now + 30000)
    expect(check()).toBe(true)
    const clock = jest.spyOn(Date, 'now').mockReturnValue(now + 30000)
    expect(check()).toBe(false)
    clock.mockReturnValue(now)
    expect(check()).toBe(false)
    writeFileSync(path, JSON.stringify({ workerId: '' }))
    expect(check()).toBe(false)
    grant(workerId, 3)
    expect(check()).toBe(true)
    writeFileSync(path, ' '.repeat(1025))
    expect(check()).toBe(false)
  })

  it('counts completed jobs from a paused round when drain resumes', async () => {
    let round = 0
    await worker(['one', 'two', '--drain', '--verbose'], async () => ++round === 1
      ? { paused: true, jobsSucceeded: 1, jobsFailed: 1 }
      : { jobsSucceeded: 0, jobsFailed: 0 })
    expect(round).toBe(2)
    expect(stripVTControlCharacters(logs.mock.calls.flat().join(' '))).toContain('2 jobs: 1 succeeded 1 failed')
  })

  it('keeps CLI drain waiting for admission and completes a subprocess after shutdown', async () => {
    const effects = join(dir, 'effects')
    const events = []
    setSQSClient({
      send: async command => {
        events.push(command.constructor.name)
        if (command.constructor.name === 'GetQueueUrlCommand') return { QueueUrl: 'https://fixture.invalid/jobs' }
        if (command.constructor.name === 'ReceiveMessageCommand') {
          expect(command.input.MaxNumberOfMessages).toBe(1)
          grant(owner, 2, false)
          process.listeners('SIGTERM').find(fn => !before[1].includes(fn))()
          return {
            Messages: [{
              Body: 'sh -c \'printf %s "$SQS_MESSAGE_ID" > "' + effects + '"\'',
              MessageId: 'late',
              ReceiptHandle: 'fresh'
            }]
          }
        }
        expect(command.input.ReceiptHandle).toBe('fresh')
        expect(readFileSync(effects, 'utf8')).toBe('late')
        return {}
      }
    })
    const pending = worker(['workerqueue', '--drain', '--receive-permit-file', path])
    await new Promise(resolve => setImmediate(resolve))
    expect(events).toEqual([])
    const owner = announcement().workerId
    grant(owner, 1)
    await pending
    expect(events).toEqual(['GetQueueUrlCommand', 'ReceiveMessageCommand', 'DeleteMessageCommand'])
    expect(JSON.parse(readFileSync(path, 'utf8'))).toMatchObject({ workerId: owner, sequence: 2, accepting: false })
  })
})
