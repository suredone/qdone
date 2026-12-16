/* eslint-env jest */

import { jest } from '@jest/globals'

import os from 'os'

/** @returns {{promise: Promise<unknown>, resolve: Function, reject: Function}} */
function gate () {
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
    Attributes: { ApproximateReceiveCount: '1', MessageGroupId: group }
  }
}

describe('qdone queue admission check', () => {
  let consumer
  let receives
  let jobs
  let started
  let worker
  let maxJobs
  let resource
  let sqs
  let custodyViolations
  let frames

  beforeEach(async () => {
    jest.resetModules()
    jest.useFakeTimers()
    resource = { free: 1000, load: 0, latency: 1 }
    jest.spyOn(os, 'freemem').mockImplementation(() => resource.free)
    jest.spyOn(os, 'totalmem').mockReturnValue(1000)
    jest.spyOn(os, 'cpus').mockReturnValue([{}, {}, {}, {}])
    const { SystemMonitor } = (await import('../src/scheduler/systemMonitor.js'))
    jest.spyOn(SystemMonitor.prototype, 'measure').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'reportLatency').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'getLatency').mockImplementation(() => resource.latency)
    jest.spyOn(SystemMonitor.prototype, 'getLoad').mockImplementation(() => resource.load)
    consumer = (await import('../src/consumer.js'))
    receives = []
    jobs = new Map()
    started = []
    custodyViolations = []
    frames = []
    jest.spyOn(console, 'error').mockImplementation(frame => {
      if (typeof frame?.maxReturnCount === 'number') frames.push(frame)
    })
    worker = undefined
    sqs = {
      send: jest.fn(async (command, { abortSignal } = {}) => {
        if (command.constructor.name === 'GetQueueUrlCommand') {
          return { QueueUrl: 'https://synthetic.invalid/' + command.input.QueueName }
        }
        if (command.constructor.name === 'ReceiveMessageCommand') {
          const pending = gate()
          const receive = { ...pending, input: command.input, pending: true }
          receives.push(receive)
          const reserved = receives.filter(entry => entry.pending)
            .reduce((sum, entry) => sum + entry.input.MaxNumberOfMessages, 0)
          const accepted = consumer.getShutdownStatus().activeJobs
          if (reserved + accepted > maxJobs) custodyViolations.push({ reserved, accepted, maxJobs })
          abortSignal.addEventListener('abort', () => {
            pending.reject(Object.assign(new Error('Synthetic receive cancellation'), { name: 'AbortError' }))
          }, { once: true })
          try { return await pending.promise } finally { receive.pending = false }
        }
        if (command.constructor.name === 'ChangeMessageVisibilityCommand') return {}
        if (command.constructor.name === 'DeleteMessageBatchCommand') {
          return { Successful: command.input.Entries.map(({ Id }) => ({ Id })) }
        }
        throw new Error('Unexpected queue operation: ' + command.constructor.name)
      }),
      destroy: jest.fn()
    }
    ;(await import('../src/sqs.js')).setSQSClient(sqs)
  })

  /** @param {number} cap @param {string[]} queues @param {object} options @returns {Promise<void>} */
  async function start (cap = 4, queues = ['feed.fifo'], options = {}) {
    maxJobs = cap
    worker = consumer.processMessages(queues, async (_queue, id) => {
      const pending = gate()
      jobs.set(id, pending)
      started.push(id)
      await pending.promise
    }, {
      prefix: 'admission-test_',
      maxConcurrentJobs: cap,
      maxMemoryPercent: 70,
      fifo: true,
      externalDedup: false,
      disableLog: true,
      killAfter: 3600,
      verbose: true,
      ...options
    })
    await jest.advanceTimersByTimeAsync(350)
  }

  /** @param {number} index @param {object[]} messages @returns {Promise<void>} */
  async function deliver (index, messages) {
    expect(messages.length).toBeLessThanOrEqual(receives[index].input.MaxNumberOfMessages)
    receives[index].resolve({ Messages: messages })
    await jest.advanceTimersByTimeAsync(1)
  }

  afterEach(async () => {
    const shutdown = consumer.requestShutdown()
    for (const pending of jobs.values()) pending.resolve()
    // Same-group jobs begin during drain, so release each newly admitted callback too.
    for (let round = 0; round < 10; round++) {
      await jest.advanceTimersByTimeAsync(250)
      for (const pending of jobs.values()) pending.resolve()
    }
    await Promise.all([worker, shutdown])
    jest.useRealTimers()
    jest.restoreAllMocks()
    expect(custodyViolations).toEqual([])
    for (const frame of frames) {
      expect(frame.maxReturnCount).toBeGreaterThanOrEqual(0)
      expect(frame.activeJobs).toBeGreaterThanOrEqual(0)
      expect(frame.allowedJobs).toBe(maxJobs - frame.maxReturnCount - frame.activeJobs)
    }
  })

  /** @param {string} name @returns {object[]} the receives sent to this queue */
  function receivesFor (name) {
    return receives.filter(receive => receive.input.QueueUrl.endsWith('_' + name))
  }

  it('sends a declined queue no receive and gives its slots to the next queue', async () => {
    const asked = []
    await start(4, ['held.fifo', 'open.fifo'], {
      batchLimit: 1,
      admitQueue: (qname, qrl) => {
        asked.push([qname, qrl])
        return !qname.endsWith('_held.fifo')
      }
    })
    await jest.advanceTimersByTimeAsync(1000)
    expect(receivesFor('held.fifo')).toHaveLength(0)
    expect(receivesFor('open.fifo')).toHaveLength(1)
    expect(asked).toContainEqual(['admission-test_held.fifo', 'https://synthetic.invalid/admission-test_held.fifo'])
    // Every pass asks again: no icehouse back-off parks the declined queue.
    expect(asked.filter(([qname]) => qname.endsWith('_held.fifo')).length).toBeGreaterThanOrEqual(3)
  })

  it('receives from a declined queue on the next pass once the check admits it', async () => {
    let open = false
    await start(4, ['held.fifo'], { batchLimit: 1, admitQueue: () => open })
    await jest.advanceTimersByTimeAsync(1000)
    expect(receives).toHaveLength(0)
    open = true
    await jest.advanceTimersByTimeAsync(350)
    expect(receivesFor('held.fifo')).toHaveLength(1)
    await deliver(0, [message('first')])
    expect(started).toEqual(['first'])
  })

  it('admits the queue when the check throws or returns anything but false', async () => {
    await start(4, ['thrown.fifo', 'silent.fifo'], {
      batchLimit: 1,
      admitQueue: qname => {
        if (qname.endsWith('_thrown.fifo')) throw new Error('Synthetic admission check failure')
        return undefined
      }
    })
    expect(receivesFor('thrown.fifo')).toHaveLength(1)
    expect(receivesFor('silent.fifo')).toHaveLength(1)
  })

  it('admits the queue when the check returns a promise, and catches its rejection', async () => {
    const unhandled = jest.fn()
    process.on('unhandledRejection', unhandled)
    try {
      await start(4, ['rejected.fifo', 'pending.fifo'], {
        batchLimit: 1,
        admitQueue: async qname => {
          if (qname.endsWith('_rejected.fifo')) throw new Error('Synthetic asynchronous admission failure')
          return false
        }
      })
      await Promise.resolve()
      expect(receivesFor('rejected.fifo')).toHaveLength(1)
      expect(receivesFor('pending.fifo')).toHaveLength(1)
      await jest.advanceTimersByTimeAsync(0)
      expect(unhandled).not.toHaveBeenCalled()
    } finally {
      process.off('unhandledRejection', unhandled)
    }
  })

  it('leaves every queue admitted without a check', async () => {
    await start(4, ['plain.fifo'], { batchLimit: 1 })
    expect(receivesFor('plain.fifo')).toHaveLength(1)
  })

  it('refuses an admission check that is not a function', async () => {
    const { getOptionsWithDefaults } = await import('../src/defaults.js')
    expect(() => getOptionsWithDefaults({ admitQueue: 'bulk_database_*' })).toThrow('admitQueue must be a function.')
    expect(getOptionsWithDefaults({}).admitQueue).toBeUndefined()
  })
})
