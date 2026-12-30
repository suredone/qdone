/* eslint-env jest */

import { jest } from '@jest/globals'

import os from 'os'

/** @returns {{promise: Promise<object>, resolve: Function, reject: Function}} */
function deferred () {
  let resolve
  let reject
  const promise = new Promise((_resolve, _reject) => { resolve = _resolve; reject = _reject })
  return { promise, resolve, reject }
}

/** @param {string} id @param {string} group @returns {object} */
function message (id, group = id) {
  return {
    MessageId: id,
    ReceiptHandle: 'receipt-' + id,
    Body: id,
    Attributes: { MessageGroupId: group, ApproximateReceiveCount: '1' }
  }
}

describe('qdone pending receives during shutdown', () => {
  let consumer
  let receive
  let callback
  let worker
  let sqs
  let aborted
  let deleted
  let callbackGate
  let failureExpected

  beforeEach(async () => {
    jest.resetModules()
    jest.useFakeTimers()
    jest.spyOn(os, 'freemem').mockReturnValue(1000)
    jest.spyOn(os, 'totalmem').mockReturnValue(1000)
    jest.spyOn(os, 'cpus').mockReturnValue([{}, {}, {}, {}])
    const { SystemMonitor } = (await import('../src/scheduler/systemMonitor.js'))
    jest.spyOn(SystemMonitor.prototype, 'measure').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'reportLatency').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'getLatency').mockReturnValue(1)
    jest.spyOn(SystemMonitor.prototype, 'getLoad').mockReturnValue(0)
    jest.spyOn(console, 'log').mockImplementation(() => {})
    jest.spyOn(console, 'error').mockImplementation(() => {})
    consumer = (await import('../src/consumer.js'))
    receive = deferred()
    failureExpected = false
    callbackGate = deferred()
    callback = jest.fn(async () => { await callbackGate.promise })
    aborted = false
    deleted = []
    worker = undefined
    sqs = {
      send: jest.fn(async (command, { abortSignal } = {}) => {
        switch (command.constructor.name) {
          case 'GetQueueUrlCommand':
            return { QueueUrl: 'https://synthetic.invalid/' + command.input.QueueName }
          case 'ReceiveMessageCommand':
            // Model a response already accepted by SQS: local cancellation cannot undo the receive.
            abortSignal.addEventListener('abort', () => { aborted = true }, { once: true })
            return receive.promise
          case 'ChangeMessageVisibilityCommand': return {}
          case 'DeleteMessageBatchCommand':
            deleted.push(...command.input.Entries.map(({ Id }) => Id))
            return { Successful: command.input.Entries.map(({ Id }) => ({ Id })) }
          default: throw new Error('Unexpected SQS operation: ' + command.constructor.name)
        }
      }),
      destroy: jest.fn()
    }
    ;(await import('../src/sqs.js')).setSQSClient(sqs)
  })

  /** @param {boolean} drainPendingReceives @param {Function} [receivePermit] @param {object} [pendingReceiveDrain] @returns {Promise<void>} */
  async function start (drainPendingReceives, receivePermit, pendingReceiveDrain) {
    worker = consumer.processMessages(['logs.fifo'], callback, {
      prefix: 'shutdown-test_',
      fifo: true,
      maxConcurrentJobs: 4,
      waitTime: 20,
      killAfter: 3600,
      externalDedup: false,
      disableLog: true,
      drainPendingReceives,
      receivePermit,
      pendingReceiveDrain
    })
    await jest.advanceTimersByTimeAsync(350)
    if (!receivePermit) expect(consumer.getShutdownStatus().receives).toBe(1)
  }

  afterEach(async () => {
    const shutdown = consumer.requestShutdown()
    const done = failureExpected ? expect(shutdown).rejects.toThrow('qdone shutdown failed') : Promise.all([worker, shutdown])
    receive.resolve({ Messages: [] })
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await done
    jest.useRealTimers()
    jest.restoreAllMocks()
  })

  function scoped (allowed = () => true) {
    return { queues: new Set(['shutdown-test_logs.fifo']), timeoutMs: 500, allowed }
  }

  it('accepts a scoped late response and lets its callback outlive the budget', async () => {
    await start(false, undefined, scoped())
    const shutdown = consumer.requestShutdown()
    expect(aborted).toBe(false)
    receive.resolve({ Messages: [message('selected')] })
    await jest.advanceTimersByTimeAsync(700)
    expect(consumer.getShutdownStatus().activeJobs).toBe(1)
    expect(aborted).toBe(false)
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await shutdown
    expect(deleted).toEqual(['selected'])
  })

  it('bounds a stuck receive and never handles or deletes its later result', async () => {
    await start(false, undefined, scoped())
    const shutdown = consumer.requestShutdown()
    await jest.advanceTimersByTimeAsync(499)
    expect(aborted).toBe(false)
    await jest.advanceTimersByTimeAsync(1501)
    expect(aborted).toBe(true)
    expect(consumer.getShutdownStatus()).toMatchObject({ phase: 'complete', cancelledReceives: 1 })
    await shutdown
    receive.resolve({ Messages: [message('expired')] })
    await jest.advanceTimersByTimeAsync(1)
    expect(callback).not.toHaveBeenCalled()
    expect(deleted).toEqual([])
  })

  it.each(['deny', 'throw', 'promise', 'removed', 'unrelated'])('respects a scoped %s decision despite global drain', async reason => {
    let grant = true
    const policy = scoped(() => {
      if (grant) return true
      if (reason === 'throw') throw new Error('denied')
      if (reason === 'promise') return Promise.reject(new Error('denied'))
      return false
    })
    if (reason === 'unrelated') policy.queues.clear()
    await start(true, undefined, policy)
    const shutdown = consumer.requestShutdown()
    expect(aborted).toBe(reason === 'unrelated')
    if (reason === 'removed') policy.queues.clear()
    else grant = false
    receive.resolve({ Messages: [message('cancelled')] })
    await jest.advanceTimersByTimeAsync(1500)
    await shutdown
    expect(callback).not.toHaveBeenCalled()
    expect(deleted).toEqual([])
    expect(consumer.getShutdownStatus().cancelledReceives).toBe(1)
  })

  it('rejects incompatible or malformed policies before receiving', async () => {
    for (const pendingReceiveDrain of [null, {}, { ...scoped(), timeoutMs: 0 }, { ...scoped(), timeoutMs: 2 ** 31 }]) {
      await expect(consumer.processMessages([], callback, { pendingReceiveDrain })).rejects.toThrow(/pendingReceiveDrain/)
    }
    await expect(consumer.processMessages([], callback, { pendingReceiveDrain: scoped(), receivePermit: () => true })).rejects.toThrow(/receivePermit/)
    await expect(consumer.processMessages([], callback, { singleMessageReceiveQueues: [] })).rejects.toThrow(/singleMessageReceiveQueues/)
    await expect(consumer.processMessages([], callback, { isSingleMessageFastPollQueue: true })).rejects.toThrow(/isSingleMessageFastPollQueue/)
    expect(sqs.send).not.toHaveBeenCalled()
  })

  it('checks the deadline again if a synchronous decision crosses the budget', async () => {
    let slow = false
    let now = 0
    jest.spyOn(performance, 'now').mockImplementation(() => now)
    await start(true, undefined, scoped(() => {
      if (slow) now += 501
      return true
    }))
    const shutdown = consumer.requestShutdown()
    slow = true
    receive.resolve({ Messages: [message('late')] })
    await jest.advanceTimersByTimeAsync(1500)
    await shutdown
    expect(callback).not.toHaveBeenCalled()
    expect(deleted).toEqual([])
  })

  it('drains exactly once if the shutdown check requests shutdown again', async () => {
    const { JobExecutor } = await import('../src/scheduler/jobExecutor.js')
    const stop = jest.spyOn(JobExecutor.prototype, 'shutdown')
    let nested
    let checks = 0
    await start(false, undefined, scoped(() => {
      if (++checks === 1) nested = consumer.requestShutdown()
      return true
    }))
    const shutdown = consumer.requestShutdown()
    receive.resolve({ Messages: [] })
    await jest.advanceTimersByTimeAsync(1500)
    await Promise.all([shutdown, nested])
    expect(stop).toHaveBeenCalledTimes(1)
    expect(checks).toBe(2)
  })

  it.each([true, false])('counts shutdown closing a pending transport once (drain %p)', async drain => {
    const { IntakeClosed } = await import('../src/receiveIntake.js')
    await start(drain)
    const shutdown = consumer.requestShutdown()
    receive.reject(new IntakeClosed('stopped during transport setup'))
    await jest.advanceTimersByTimeAsync(1500)
    await shutdown
    expect(consumer.getShutdownStatus().cancelledReceives).toBe(1)
    expect(callback).not.toHaveBeenCalled()
  })

  it('reports a busy first registration and cancels a later one without waiting for it', async () => {
    expect(consumer.getShutdownStatus()).toEqual({ phase: 'running' })
    await start(true)
    const second = consumer.processMessages(['other.fifo'], callback, {
      prefix: 'shutdown-test_', fifo: true, maxConcurrentJobs: 1, disableLog: true
    })
    await jest.advanceTimersByTimeAsync(350)
    const before = consumer.getShutdownStatus()
    const shutdown = consumer.requestShutdown()
    const cancelledAtStop = aborted
    receive.resolve({ Messages: [message('accepted')] })
    await jest.advanceTimersByTimeAsync(50)
    const during = consumer.getShutdownStatus()
    const closed = sqs.destroy.mock.calls.length
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await Promise.all([shutdown, second])
    expect(before).toMatchObject({ receives: 2, listeners: 2 })
    expect(cancelledAtStop).toBe(true)
    expect(during).toMatchObject({ phase: 'draining', cancelledReceives: 1, activeJobs: 1, listeners: 1 })
    expect(closed).toBe(0)
    expect(deleted).toEqual(['accepted'])
    expect(sqs.destroy).toHaveBeenCalledTimes(1)
    expect(consumer.getShutdownStatus()).toMatchObject({ phase: 'complete', activeJobs: 0, confirmedDeletes: 1 })
  })

  it('sums separate jobs but takes the maximum running age and awaits both settlements', async () => {
    const original = sqs.send.getMockImplementation()
    const other = deferred()
    sqs.send.mockImplementation((command, options) => {
      if (command.constructor.name === 'ReceiveMessageCommand' && command.input.QueueUrl.endsWith('other.fifo')) return other.promise
      return original(command, options)
    })
    await start(true)
    const second = consumer.processMessages(['other.fifo'], callback, {
      prefix: 'shutdown-test_', fifo: true, maxConcurrentJobs: 1, disableLog: true, drainPendingReceives: true
    })
    await jest.advanceTimersByTimeAsync(350)
    const shutdown = consumer.requestShutdown()
    receive.resolve({ Messages: [message('early')] })
    await jest.advanceTimersByTimeAsync(200)
    other.resolve({ Messages: [message('late')] })
    await jest.advanceTimersByTimeAsync(300)
    const status = consumer.getShutdownStatus()
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await Promise.all([shutdown, second])
    expect(status).toMatchObject({ activeJobs: 2, runningJobs: 2, longestRunningMs: 500 })
    expect(deleted.sort()).toEqual(['early', 'late'])
    expect(consumer.getShutdownStatus()).toMatchObject({ confirmedDeletes: 2, pendingDeletes: 0 })
  })

  it('waits for all registrations even when one shutdown fails', async () => {
    const { JobExecutor } = await import('../src/scheduler/jobExecutor.js')
    const stop = JobExecutor.prototype.shutdown
    const late = deferred()
    const failure = new Error('synthetic cleanup failure')
    failureExpected = true
    const spy = jest.spyOn(JobExecutor.prototype, 'shutdown').mockImplementationOnce(async function () {
      await stop.call(this)
      await late.promise
    }).mockImplementationOnce(async function () {
      await stop.call(this)
      throw failure
    })
    await start(false)
    const second = consumer.processMessages(['other.fifo'], callback, { prefix: 'shutdown-test_', fifo: true, disableLog: true })
    await jest.advanceTimersByTimeAsync(350)
    const shutdown = consumer.requestShutdown()
    const results = Promise.allSettled([shutdown, consumer.requestShutdown(), worker, second])
    receive.resolve({ Messages: [] })
    await jest.advanceTimersByTimeAsync(1500)
    const calls = spy.mock.calls.length
    expect(sqs.destroy).not.toHaveBeenCalled()
    late.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    for (const result of await results) {
      expect(result.status).toBe('rejected')
      expect(result.reason.errors).toEqual([failure])
    }
    expect(calls).toBe(2)
    expect(sqs.destroy).toHaveBeenCalledTimes(1)
    expect(consumer.getShutdownStatus().phase).toBe('failed')
  })

  it('uses one shutdown deadline even if an earlier policy takes time', async () => {
    let now = 0
    jest.spyOn(performance, 'now').mockImplementation(() => now)
    await start(false, undefined, scoped(() => {
      now += 501
      return true
    }))
    const second = consumer.processMessages(['other.fifo'], callback, {
      prefix: 'shutdown-test_',
      fifo: true,
      maxConcurrentJobs: 1,
      disableLog: true,
      pendingReceiveDrain: { ...scoped(), queues: new Set(['shutdown-test_other.fifo']) }
    })
    await jest.advanceTimersByTimeAsync(350)
    const shutdown = consumer.requestShutdown()
    receive.resolve({ Messages: [message('late')] })
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await Promise.all([shutdown, second])
    expect(callback).not.toHaveBeenCalled()
    expect(consumer.getShutdownStatus().cancelledReceives).toBe(2)
    expect(deleted).toEqual([])
  })

  it('boots closed, resumes, then drains a late receive even if authority expired', async () => {
    let allowed = false
    await start(false, () => allowed)
    expect(consumer.getShutdownStatus().receives).toBe(0)
    allowed = true
    await jest.advanceTimersByTimeAsync(300)
    expect(consumer.getShutdownStatus().receives).toBe(1)
    allowed = false
    const shutdown = consumer.requestShutdown()
    expect(aborted).toBe(false)
    receive.resolve({ Messages: [message('accepted')] })
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await shutdown
    expect(callback).toHaveBeenCalledTimes(1)
    expect(deleted).toEqual(['accepted'])
    expect(consumer.getShutdownStatus().receives).toBe(0)
  })

  it('drains and deletes a response delivered after shutdown instead of abandoning its messages', async () => {
    await start(true)
    let finished = false
    const shutdown = consumer.requestShutdown().then(() => { finished = true })
    await jest.advanceTimersByTimeAsync(1)
    expect(aborted).toBe(false)
    expect(finished).toBe(false)
    receive.resolve({ Messages: [message('accepted')] })
    await jest.advanceTimersByTimeAsync(1)
    expect(callback).toHaveBeenCalledTimes(1)
    expect(callback.mock.calls[0][1]).toBe('accepted')
    expect(finished).toBe(false)
    expect(deleted).toEqual([])
    expect(sqs.destroy).not.toHaveBeenCalled()
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await shutdown
    expect(deleted).toEqual(['accepted'])
    expect(finished).toBe(true)
    expect(sqs.send.mock.calls.filter(([command]) => command.constructor.name === 'ReceiveMessageCommand'))
      .toHaveLength(1)
  })

  it('preserves FIFO ordering and leaves failed work unacknowledged during the final receive drain', async () => {
    callback.mockImplementation(async (_queue, id) => {
      if (id === 'failed') {
        await callbackGate.promise
        throw new Error('Synthetic job failure')
      }
    })
    await start(true)
    const shutdown = consumer.requestShutdown()
    receive.resolve({ Messages: [message('failed', 'a'), message('successor', 'a'), message('independent', 'b')] })
    await jest.advanceTimersByTimeAsync(1)
    expect(callback.mock.calls.map(args => args[1])).toEqual(['failed', 'independent'])
    callbackGate.resolve()
    await jest.advanceTimersByTimeAsync(1500)
    await shutdown
    expect(callback.mock.calls.map(args => args[1])).toEqual(['failed', 'independent', 'successor'])
    expect(deleted.sort()).toEqual(['independent', 'successor'])
  })

  it('waits for an empty twenty-second poll without opening another receive', async () => {
    await start(true)
    let finished = false
    const shutdown = consumer.requestShutdown().then(() => { finished = true })
    await jest.advanceTimersByTimeAsync(20000)
    expect(aborted).toBe(false)
    expect(finished).toBe(false)
    receive.resolve({ Messages: [] })
    await jest.advanceTimersByTimeAsync(1)
    await shutdown
    expect(callback).not.toHaveBeenCalled()
    expect(deleted).toEqual([])
    expect(sqs.send.mock.calls.filter(([command]) => command.constructor.name === 'ReceiveMessageCommand'))
      .toHaveLength(1)
  })

  it('releases a failed receive during shutdown without starting work or another receive', async () => {
    await start(true)
    const shutdown = consumer.requestShutdown()
    receive.reject(new Error('Synthetic receive failure'))
    await jest.advanceTimersByTimeAsync(1)
    await shutdown
    expect(consumer.getShutdownStatus()).toMatchObject({ phase: 'complete', receives: 0, activeJobs: 0 })
    expect(callback).not.toHaveBeenCalled()
    expect(deleted).toEqual([])
    expect(sqs.send.mock.calls.filter(([command]) => command.constructor.name === 'ReceiveMessageCommand'))
      .toHaveLength(1)
  })

  it.each([false, undefined])('retains cancellation without explicit opt-in (%s)', async optIn => {
    await start(optIn)
    const shutdown = consumer.requestShutdown()
    await jest.advanceTimersByTimeAsync(1)
    expect(aborted).toBe(true)
    receive.reject(Object.assign(new Error('Synthetic canceled poll'), { name: 'AbortError' }))
    await jest.advanceTimersByTimeAsync(1)
    await shutdown
    expect(callback).not.toHaveBeenCalled()
    expect(deleted).toEqual([])
  })
})
