import { jest } from '@jest/globals'
import childProcess from 'node:child_process'

const exec = jest.fn()
const cleanup = jest.fn()
jest.unstable_mockModule('child_process', () => ({ ...childProcess, exec }))
jest.unstable_mockModule('tree-kill', () => ({ default: jest.fn() }))
jest.unstable_mockModule('../src/dedup.js', () => ({ dedupSuccessfullyProcessed: cleanup }))

function deferred () {
  let resolve, reject
  const promise = new Promise((_resolve, _reject) => { resolve = _resolve; reject = _reject })
  return { promise, resolve, reject }
}

describe('serial command visibility', () => {
  let worker, renewals, deletes, extension, deletion, finish, job, log

  beforeEach(async () => {
    jest.resetModules()
    jest.useFakeTimers()
    jest.clearAllMocks()
    log = jest.spyOn(console, 'log').mockImplementation(() => {})
    worker = await import('../src/worker.js')
    const { setSQSClient } = await import('../src/sqs.js')
    exec.mockImplementation((_command, _options, done) => {
      finish = done
      return { pid: 1300 }
    })
    job = { Body: 'private-command', MessageId: 'same', ReceiptHandle: 'original-receipt' }
    extension = deferred()
    deletion = deferred()
    renewals = []
    deletes = []
    setSQSClient({
      send: async (command, options) => {
        switch (command.constructor.name) {
          case 'GetQueueUrlCommand': return { QueueUrl: 'https://queue.invalid/work' }
          case 'ReceiveMessageCommand': return { Messages: [job] }
          case 'ChangeMessageVisibilityCommand':
            renewals.push({ ...command.input, signal: options?.abortSignal })
            return extension.promise
          case 'DeleteMessageCommand':
            deletes.push(command.input.ReceiptHandle)
            return deletion.promise
          default: throw new Error('unexpected operation')
        }
      }
    })
  })

  afterEach(() => {
    jest.restoreAllMocks()
    jest.useRealTimers()
  })

  function start (options = {}) {
    return worker.executeJob(job, 'work', 'https://queue.invalid/work', { killAfter: 300, ...options })
  }

  it.each(['success', 'failure'])('does not rearm a late renewal after child %s', async outcome => {
    const result = start()
    await jest.advanceTimersByTimeAsync(15001)
    expect(renewals).toHaveLength(1)
    finish(outcome === 'failure' ? new Error('failed') : null)
    await jest.advanceTimersByTimeAsync(1)
    extension.resolve({})
    await jest.advanceTimersByTimeAsync(30001)
    deletion.resolve({})
    expect((await result).jobsSucceeded).toBe(outcome === 'success' ? 1 : 0)
    expect(renewals).toHaveLength(1)
    expect(renewals[0].signal.aborted).toBe(true)
    expect(deletes).toEqual(outcome === 'success' ? ['original-receipt'] : [])
    expect(cleanup).toHaveBeenCalledTimes(deletes.length)
  })

  it('ignores stale errors after redelivery of the same message', async () => {
    const result = start()
    await jest.advanceTimersByTimeAsync(15001)
    finish(new Error('failed'))
    await result
    log.mockClear()
    job = { ...job, ReceiptHandle: 'fresh' }
    const fresh = start()
    extension.reject(Object.assign(new Error('private'), { name: 'ReceiptHandleIsInvalid' }))
    await jest.advanceTimersByTimeAsync(1)
    finish(null)
    deletion.resolve({})
    expect((await fresh).jobsSucceeded).toBe(1)
    expect(deletes).toEqual(['fresh'])
    expect(cleanup).toHaveBeenCalledTimes(1)
    expect(log).not.toHaveBeenCalled()
  })

  it.each(['ReceiptHandleIsInvalid', 'MessageNotInflight'])('keeps the child but retires the receipt on %s', async name => {
    const result = worker.listen(['work'], { killAfter: 300 })
    await jest.advanceTimersByTimeAsync(15010)
    extension.reject(Object.assign(new Error('private-error'), { name }))
    await jest.advanceTimersByTimeAsync(1)
    finish(null)
    deletion.resolve({})
    expect(await result).toMatchObject({ jobsSucceeded: 1, unsettledReceipts: 1 })
    expect(deletes).toEqual([])
    expect(cleanup).not.toHaveBeenCalled()
    expect(log).toHaveBeenCalledTimes(1)
    expect(JSON.parse(log.mock.calls[0][0])).toMatchObject({ event: 'SERIAL_RECEIPT_LOST', code: name })
    expect(log.mock.calls[0][0]).not.toMatch(/private|original-receipt/)
  })

  it('never borrows a superseding handle for visibility, delete or cleanup', async () => {
    const result = start({ disableLog: true })
    job.ReceiptHandle = 'replacement'
    await jest.advanceTimersByTimeAsync(15010)
    extension.resolve({})
    finish(null)
    deletion.resolve({})
    expect(await result).toMatchObject({ jobsSucceeded: 1, unsettledReceipts: 1 })
    expect(renewals).toEqual([])
    expect(deletes).toEqual([])
    expect(cleanup).not.toHaveBeenCalled()
    expect(log).not.toHaveBeenCalled()
  })

  it('skips stale cleanup when the handle changes during a successful delete', async () => {
    const result = start()
    finish(null)
    await jest.advanceTimersByTimeAsync(1)
    expect(deletes).toEqual(['original-receipt'])
    job.ReceiptHandle = 'replacement'
    deletion.resolve({})
    expect(await result).toMatchObject({ jobsSucceeded: 1, unsettledReceipts: 1 })
    expect(cleanup).not.toHaveBeenCalled()
  })

  it.each([true, false])('redacts failure after confirmed loss and respects disableLog %p', async disableLog => {
    const result = start({ disableLog })
    await jest.advanceTimersByTimeAsync(15001)
    extension.reject(Object.assign(new Error('private'), { name: 'MessageNotInflight' }))
    await jest.advanceTimersByTimeAsync(1)
    finish(new Error('private-error'), 'private-output', 'private-error')
    expect(await result).toEqual({ noJobs: 0, jobsSucceeded: 0, jobsFailed: 1, unsettledReceipts: 1 })
    expect(log).toHaveBeenCalledTimes(disableLog ? 0 : 2)
    expect(JSON.stringify(log.mock.calls)).not.toMatch(/private|original-receipt/)
    expect(deletes).toEqual([])
    expect(cleanup).not.toHaveBeenCalled()
  })

  it.each([[43200, []], [43143, [37]]])('limits renewal by the original receive start (%i seconds earlier)', async (elapsed, expected) => {
    const requestedAt = performance.now() - elapsed * 1000
    const result = worker.executeJob(job, 'work', 'https://queue.invalid/work', { killAfter: 360000 }, requestedAt)
    extension.resolve({})
    await jest.advanceTimersByTimeAsync(20000)
    finish(null)
    deletion.resolve({})
    await result
    expect(renewals.map(r => r.VisibilityTimeout)).toEqual(expected)
  })

  it('retains renewal while a command drains on shutdown', async () => {
    const result = start()
    worker.requestShutdown()
    extension.resolve({})
    await jest.advanceTimersByTimeAsync(45010)
    expect(renewals.map(r => r.VisibilityTimeout)).toEqual([60, 120])
    finish(null)
    deletion.resolve({})
    expect((await result).jobsSucceeded).toBe(1)
    expect(deletes).toEqual(['original-receipt'])
  })

  it('does not infer loss from ambiguous failure or error text', async () => {
    const result = start()
    await jest.advanceTimersByTimeAsync(15001)
    extension.reject(new Error('MessageNotInflight'))
    await jest.advanceTimersByTimeAsync(1)
    finish(null)
    deletion.resolve({})
    expect((await result).jobsSucceeded).toBe(1)
    expect(deletes).toEqual(['original-receipt'])
    expect(cleanup).toHaveBeenCalledTimes(1)
  })

  it('times the next renewal from dispatch even when the last response took 35 seconds', async () => {
    const result = start()
    await jest.advanceTimersByTimeAsync(50000)
    expect(renewals).toHaveLength(1)
    extension.resolve({})
    await jest.advanceTimersByTimeAsync(1)
    finish(null)
    deletion.resolve({})
    await result
    expect(renewals.map(r => r.VisibilityTimeout)).toEqual([60, 120])
  })

  it.each([[30, []], [40, [24]]])('uses whole seconds and never shortens the initial visibility (killAfter %i)', async (killAfter, expected) => {
    const now = jest.spyOn(performance, 'now').mockReturnValue(0)
    const result = start({ killAfter })
    extension.resolve({})
    now.mockReturnValue(15009)
    jest.setSystemTime(Date.now() + 9)
    await jest.advanceTimersByTimeAsync(15000)
    finish(null)
    deletion.resolve({})
    await result
    expect(renewals.map(r => r.VisibilityTimeout)).toEqual(expected)
  })
})
