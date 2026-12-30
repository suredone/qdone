import { jest } from '@jest/globals'
import { mkdtempSync, rmSync, writeFileSync, readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { filePermit } from '../src/receivePermitFile.js'
import { worker } from '../src/cli.js'
import { setSQSClient } from '../src/sqs.js'

describe('local worker permits', () => {
  let dir, path, logs
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'qdone-permit-'))
    path = join(dir, 'permit')
    logs = jest.spyOn(console, 'error').mockImplementation(() => {})
  })
  afterEach(() => {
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
    grant(workerId, 3)
    expect(check()).toBe(true)
    writeFileSync(path, ' '.repeat(1025))
    expect(check()).toBe(false)
  })

  it('keeps CLI drain waiting for admission and completes a subprocess after shutdown', async () => {
    const effects = join(dir, 'effects')
    const before = ['SIGINT', 'SIGTERM'].map(signal => process.listeners(signal))
    const events = []
    let owner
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
    try {
      const pending = worker(['workerqueue', '--drain', '--receive-permit-file', path])
      await new Promise(resolve => setImmediate(resolve))
      expect(events).toEqual([])
      owner = announcement().workerId
      grant(owner, 1)
      await pending
      expect(events).toEqual(['GetQueueUrlCommand', 'ReceiveMessageCommand', 'DeleteMessageCommand'])
      expect(JSON.parse(readFileSync(path, 'utf8'))).toMatchObject({ workerId: owner, sequence: 2, accepting: false })
    } finally {
      for (const [i, signal] of ['SIGINT', 'SIGTERM'].entries()) {
        for (const fn of process.listeners(signal)) {
          if (!before[i].includes(fn)) process.removeListener(signal, fn)
        }
      }
    }
  })
})
