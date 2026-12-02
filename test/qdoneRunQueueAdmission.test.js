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

/** @param {string} prefix @param {number} count @param {(index: number) => string} group @returns {object[]} */
function batch (prefix, count, group = index => prefix + index) {
  return Array.from({ length: count }, (_, index) => message(prefix + index, group(index)))
}

// Each pass of the consumer loop is 300 ms apart. Receives are recorded with the queue they were sent to and the
// number of messages they asked for; a pass that sends nothing records nothing.
describe('qdone run-queue admission', () => {
  let consumer
  let receives
  let jobs
  let started
  let running
  let inline
  let worker
  let resource
  let sqs
  let frames
  let visibilityGates
  let holdVisibility
  let maxRunning
  let autoDeliver

  beforeEach(async () => {
    jest.resetModules()
    jest.useFakeTimers()
    // Keep queues in the order they are listed, so tests can say which queue is polled first.
    jest.spyOn(Math, 'random').mockReturnValue(0.5)
    // children: callbacks register a child PID as SureDone's worker does; jobMs: callbacks finish on their own.
    resource = { free: 1000, load: 0, latency: 1, runQueue: 0, cores: 4, children: false, jobMs: undefined }
    jest.spyOn(os, 'freemem').mockImplementation(() => resource.free)
    jest.spyOn(os, 'totalmem').mockReturnValue(1000)
    jest.spyOn(os, 'cpus').mockImplementation(() => new Array(resource.cores).fill({}))
    const { SystemMonitor } = (await import('../src/scheduler/systemMonitor.js'))
    jest.spyOn(SystemMonitor.prototype, 'measure').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'reportLatency').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'getLatency').mockImplementation(() => resource.latency)
    jest.spyOn(SystemMonitor.prototype, 'getLoad').mockImplementation(() => resource.load)
    jest.spyOn(SystemMonitor.prototype, 'getRunQueue').mockImplementation(() =>
      typeof resource.runQueue === 'function' ? resource.runQueue() : resource.runQueue)
    consumer = (await import('../src/consumer.js'))
    receives = []
    jobs = new Map()
    started = []
    running = new Set()
    inline = new Set()
    frames = []
    visibilityGates = []
    holdVisibility = false
    maxRunning = 0
    autoDeliver = new Map()
    jest.spyOn(console, 'error').mockImplementation(frame => {
      if (frame && typeof frame === 'object' && 'pendingStarts' in frame) frames.push(frame)
    })
    worker = undefined
    sqs = {
      send: jest.fn(async (command, { abortSignal } = {}) => {
        const name = command.constructor.name
        if (name === 'GetQueueUrlCommand') return { QueueUrl: 'https://synthetic.invalid/' + command.input.QueueName }
        if (name === 'ReceiveMessageCommand') {
          const pending = gate()
          const queue = command.input.QueueUrl.split('/').pop().replace('rq-test_', '')
          const receive = { ...pending, queue, max: command.input.MaxNumberOfMessages, pending: true }
          receives.push(receive)
          if (autoDeliver.has(queue)) {
            receive.pending = false
            return { Messages: autoDeliver.get(queue)(receive.max) }
          }
          abortSignal?.addEventListener('abort', () => {
            pending.reject(Object.assign(new Error('Synthetic receive cancellation'), { name: 'AbortError' }))
          }, { once: true })
          try { return await pending.promise } finally { receive.pending = false }
        }
        if (name === 'ChangeMessageVisibilityCommand') {
          if (!holdVisibility) return {}
          const pending = gate()
          visibilityGates.push(pending)
          return pending.promise
        }
        if (name === 'DeleteMessageBatchCommand') {
          return { Successful: command.input.Entries.map(({ Id }) => ({ Id })) }
        }
        throw new Error('Unexpected queue operation: ' + name)
      }),
      destroy: jest.fn()
    }
    ;(await import('../src/sqs.js')).setSQSClient(sqs)
  })

  afterEach(async () => {
    holdVisibility = false
    for (const pending of visibilityGates) pending.resolve({})
    const shutdown = consumer.requestShutdown()
    for (const pending of jobs.values()) pending.resolve()
    for (let round = 0; round < 10; round++) {
      await jest.advanceTimersByTimeAsync(250)
      for (const pending of jobs.values()) pending.resolve()
    }
    await Promise.all([worker, shutdown])
    jest.useRealTimers()
    jest.restoreAllMocks()
  })

  /** @param {string[]} queues @param {object} options @returns {Promise<void>} */
  async function start (queues, options = {}) {
    worker = consumer.processMessages(queues, async (_queue, id, attributes) => {
      const pending = gate()
      jobs.set(id, pending)
      started.push(id)
      if (inline.has(id)) await attributes.registerInlineExecution()
      else if (resource.children) attributes.registerPid(100000 + started.length)
      running.add(id)
      maxRunning = Math.max(maxRunning, running.size)
      if (resource.jobMs !== undefined) setTimeout(pending.resolve, resource.jobMs)
      try {
        await pending.promise
      } finally {
        running.delete(id)
      }
    }, {
      prefix: 'rq-test_',
      maxConcurrentJobs: 100,
      maxMemoryPercent: 70,
      fifo: false,
      externalDedup: false,
      disableLog: true,
      killAfter: 3600,
      verbose: true,
      ...options
    })
    // The first pass runs before the queue list resolves; the second, at 300 ms, sends the first receives.
    await jest.advanceTimersByTimeAsync(350)
  }

  /** @param {number} count @returns {Promise<void>} */
  async function passes (count = 1) {
    await jest.advanceTimersByTimeAsync(300 * count)
  }

  /** @param {object} receive @param {object[]} messages @returns {Promise<void>} */
  async function deliver (receive, messages) {
    expect(messages.length).toBeLessThanOrEqual(receive.max)
    receive.resolve({ Messages: messages })
    await jest.advanceTimersByTimeAsync(1)
  }

  /** @param {string} queue @returns {number[]} */
  function sizes (queue) {
    return receives.filter(receive => receive.queue === queue).map(receive => receive.max)
  }

  /** @returns {object} */
  function lastFrame () {
    return frames[frames.length - 1]
  }

  it('fills a burst up to three runnable tasks per core and no further', async () => {
    resource.runQueue = () => running.size
    resource.children = true
    await start(['hot'])
    expect(sizes('hot')).toEqual([10])
    await deliver(receives[0], batch('a', 10))
    expect(started).toHaveLength(10)

    // The ten children have registered, so the read counts them once; two of the twelve are left.
    await passes()
    expect(sizes('hot')).toEqual([10, 2])
    expect(lastFrame()).toMatchObject({ runQueue: 10, pendingStarts: 0, startHeadroom: 2, jobsLeft: 2 })
    await deliver(receives[1], batch('b', 2))

    await passes(5)
    expect(sizes('hot')).toEqual([10, 2])
    expect(maxRunning).toBe(12)

    // Work that finishes leaves the run queue, and the next pass takes its place.
    for (const id of ['a0', 'a1', 'a2', 'a3', 'a4']) jobs.get(id).resolve()
    await passes()
    expect(sizes('hot')).toEqual([10, 2, 5])
  })

  it('keeps refilling short-lived children every pass, as 2.3.2 does, when the line has room for them', async () => {
    // Six batch-one queues that always have a message; each child is runnable from its start and lives 450 ms, so
    // the read sees the previous pass's six, and six more fit under the four-core line of twelve.
    resource.runQueue = () => running.size
    resource.children = true
    resource.jobMs = 450
    const queues = ['q0', 'q1', 'q2', 'q3', 'q4', 'q5']
    for (const queue of queues) autoDeliver.set(queue, () => [message(queue + '-' + receives.length)])
    await start(queues, { batchLimit: 1 })
    await passes(10)
    for (const queue of queues) expect(sizes(queue)).toHaveLength(11)
    expect(maxRunning).toBe(12)
  })

  it('without a readable run queue admits the same burst past that line, as 2.3.2 does', async () => {
    resource.runQueue = undefined
    await start(['hot'])
    await deliver(receives[0], batch('a', 10))
    await passes()
    await deliver(receives[1], batch('b', 10))
    await passes()
    expect(sizes('hot')).toEqual([10, 10, 10])
    expect(lastFrame()).toMatchObject({ runQueue: undefined, startHeadroom: undefined })
    expect(lastFrame().jobsLeft).toBe(lastFrame().targetJobs)
    expect(lastFrame().jobsLeft).toBeGreaterThan(12)
  })

  it('debits a job entered after the previous pass began even when the read does not show it yet', async () => {
    // Children that are not runnable at the moment of the read (still being created, or briefly blocked).
    resource.runQueue = 0
    await start(['hot', 'other'])
    expect(sizes('hot')).toEqual([10])
    expect(sizes('other')).toEqual([2])
    await deliver(receives[0], batch('a', 10))
    receives[1].resolve({ Messages: [] })
    await passes()
    expect(lastFrame()).toMatchObject({ runQueue: 0, youngReserved: 0, pendingStarts: 10, startHeadroom: 2 })
    expect(sizes('hot')).toEqual([10, 2])

    // One read after entry the debit ends: by then the read has had its chance to see the child.
    await passes()
    expect(lastFrame()).toMatchObject({ pendingStarts: 0, youngReserved: 2 })
  })

  it('debits a received job whose callback has not been entered yet', async () => {
    // A short kill-after makes the executor confirm a shorter visibility before entering the callback.
    holdVisibility = true
    await start(['hot', 'other'], { killAfter: 60 })
    expect(sizes('hot')).toEqual([10])
    await deliver(receives[0], batch('a', 10))
    receives[1].resolve({ Messages: [] })
    expect(started).toEqual([])
    expect(consumer.getShutdownStatus()).toMatchObject({ runningJobs: 10 })

    await passes(3)
    expect(lastFrame()).toMatchObject({ runQueue: 0, pendingStarts: 10, startHeadroom: 2 })
    expect(sizes('hot')).toEqual([10, 2])

    holdVisibility = false
    for (const pending of visibilityGates.splice(0)) pending.resolve({})
    await jest.advanceTimersByTimeAsync(1)
    expect(started).toHaveLength(10)
    await passes()
    expect(lastFrame()).toMatchObject({ pendingStarts: 10 })
    await passes()
    expect(lastFrame()).toMatchObject({ pendingStarts: 0 })
  })

  it('counts a FIFO job waiting behind its group only once it starts', async () => {
    // Callbacks that do not register a process, so a start stays debited through the first read after it.
    resource.external = 0
    resource.runQueue = () => running.size + resource.external
    inline.add('b0')
    await start(['hot.fifo'], { fifo: true })
    await deliver(receives[0], batch('a', 10, () => 'one-group'))
    expect(started).toEqual(['a0'])
    expect(consumer.getShutdownStatus()).toMatchObject({ runningJobs: 1, waitingJobs: 9 })

    // Only the running head is debited: 12 - 1 (read) - 1 (entered since the last pass) leaves 10.
    await passes()
    expect(sizes('hot.fifo')).toEqual([10, 10])
    expect(lastFrame()).toMatchObject({ runQueue: 1, pendingStarts: 1, startHeadroom: 10 })

    // The successor starts when its predecessor finishes and is debited from then: with an inline job and unrelated
    // load of 8 the read is 10, and the next receive gets 12 - 10 - 1 = 1.
    await deliver(receives[1], [message('b0')])
    resource.external = 8
    jobs.get('a0').resolve()
    await jest.advanceTimersByTimeAsync(1)
    expect(started).toEqual(['a0', 'b0', 'a1'])
    await passes()
    expect(lastFrame()).toMatchObject({ runQueue: 10, pendingStarts: 1, startHeadroom: 1 })
    expect(sizes('hot.fifo')).toEqual([10, 10, 1])
  })

  it('stops debiting an inline callback once it registers, since it runs on the worker itself', async () => {
    for (let index = 0; index < 10; index++) inline.add('a' + index)
    await start(['hot'])
    await deliver(receives[0], batch('a', 10))
    expect(started).toHaveLength(10)
    await passes()
    expect(lastFrame()).toMatchObject({ runQueue: 0, pendingStarts: 0, startHeadroom: 12 })
    expect(sizes('hot')).toEqual([10, 10])
  })

  it('admits no inline work either while unrelated work holds the host at the line', async () => {
    for (let index = 0; index < 10; index++) inline.add('a' + index)
    await start(['hot'])
    await deliver(receives[0], batch('a', 10))
    resource.runQueue = 12
    await passes(4)
    expect(sizes('hot')).toEqual([10])
    expect(lastFrame()).toMatchObject({ runQueue: 12, pendingStarts: 0, startHeadroom: 0, jobsLeft: 0 })
  })

  it('does not debit a registered child the read already counts', async () => {
    resource.children = true
    await start(['hot', 'other'])
    await deliver(receives[0], batch('a', 10))
    receives[1].resolve({ Messages: [] })
    await passes()
    expect(lastFrame()).toMatchObject({ runQueue: 0, pendingStarts: 0, startHeadroom: 12 })
    expect(sizes('hot')).toEqual([10, 10])
  })

  it('debits receives the previous pass sent, so they cannot be spent twice when they return together', async () => {
    resource.runQueue = () => running.size
    await start(['a', 'b', 'c'])
    expect(receives.map(receive => [receive.queue, receive.max])).toEqual([['a', 10], ['b', 2]])

    await passes()
    expect(sizes('c')).toEqual([])
    expect(lastFrame()).toMatchObject({ youngReserved: 12, startHeadroom: 0 })

    await deliver(receives[0], batch('a', 10))
    await deliver(receives[1], batch('b', 2))
    await passes(4)
    expect(maxRunning).toBe(12)
    expect(sizes('c')).toEqual([])
  })

  it('still runs what receives already sent return when unrelated load rises first (stated residual)', async () => {
    // The debit stops a second pass spending the same headroom; it cannot take back a receive SQS already has.
    resource.external = 0
    resource.runQueue = () => running.size + resource.external
    await start(['a', 'b', 'c'])
    expect(receives.map(receive => [receive.queue, receive.max])).toEqual([['a', 10], ['b', 2]])
    resource.external = 12
    await deliver(receives[0], batch('a', 10))
    await deliver(receives[1], batch('b', 2))
    expect(running.size).toBe(12)
    await passes(3)
    expect(sizes('c')).toEqual([])
    expect(lastFrame()).toMatchObject({ runQueue: 24, jobsLeft: 0 })
  })

  it('takes turns between ready queues while the cap leaves room for only one', async () => {
    // Two queues that always return at once, jobs that finish before the next pass, and unrelated load leaving one
    // slot. Without the turn order the first-listed queue would take every slot.
    resource.runQueue = 11
    resource.jobMs = 100
    autoDeliver.set('hot', () => [message('hot-' + receives.length)])
    autoDeliver.set('sparse', () => [message('sparse-' + receives.length)])
    await start(['hot', 'sparse'], { batchLimit: 1, maxConcurrentJobs: 250 })
    await passes(5)
    expect(receives.map(receive => receive.queue)).toEqual(['hot', 'sparse', 'hot', 'sparse', 'hot', 'sparse'])
  })

  it('serves every ready queue once before any queue twice while the cap binds', async () => {
    resource.runQueue = 10
    resource.jobMs = 100
    const queues = ['q0', 'q1', 'q2', 'q3', 'q4']
    for (const queue of queues) autoDeliver.set(queue, () => [message(queue + '-' + receives.length)])
    await start(queues, { batchLimit: 1, maxConcurrentJobs: 250 })
    await passes(4)
    expect(receives.map(receive => receive.queue)).toEqual(['q0', 'q1', 'q2', 'q3', 'q4', 'q0', 'q1', 'q2', 'q3', 'q4'])
  })

  it('keeps a waiting queue ahead of queues that leave the list and come back', async () => {
    // Two competitors take turns being listed (as discovery or the icehouse can do), one slot per pass. Before, a
    // competitor that came back was ranked as never served and passed the queue that stayed, every pass.
    const { QueueManager } = (await import('../src/scheduler/queueManager.js'))
    let listing = 0
    jest.spyOn(QueueManager.prototype, 'getPairs').mockImplementation(function () {
      const competitor = listing++ % 2 ? 'b' : 'a'
      return this.selectedPairs.filter(({ qname }) => qname.endsWith('_ready') || qname.endsWith('_' + competitor))
    })
    resource.runQueue = 11
    resource.jobMs = 100
    for (const queue of ['ready', 'a', 'b']) autoDeliver.set(queue, () => [message(queue + '-' + receives.length)])
    await start(['ready', 'a', 'b'])
    await passes(7)
    // Each queue is served in the order of its last turn, so the one that stays waits behind at most the two others.
    expect(receives.map(receive => receive.queue)).toEqual(['ready', 'ready', 'b', 'a', 'ready', 'a', 'b', 'ready'])
  })

  it.each([
    ['cannot be read', undefined],
    ['leaves room', 0]
  ])('keeps 2.3.2\'s queue order when the run queue %s and something else limits the pass', async (_label, runQueue) => {
    // One slot from --max-concurrent-jobs, not from the cap: 2.3.2 takes the queues in the order the queue manager
    // gives them (fixed to the listed order here), every pass.
    resource.runQueue = runQueue
    resource.jobMs = 100
    for (const queue of ['a', 'b', 'c']) autoDeliver.set(queue, () => [message(queue + '-' + receives.length)])
    await start(['a', 'b', 'c'], { batchLimit: 1, maxConcurrentJobs: 1 })
    await passes(3)
    expect(receives.map(receive => receive.queue)).toEqual(['a', 'a', 'a', 'a'])
  })

  it('serves a sparse queue on the next pass while older empty long polls hold more than the line', async () => {
    // Sixteen cores: four empty polls ask for 40 and another for 8, the whole line of 48.
    resource.cores = 16
    await start(['e1', 'e2', 'e3', 'e4', 'e5', 'sparse'])
    expect(receives.map(receive => [receive.queue, receive.max]))
      .toEqual([['e1', 10], ['e2', 10], ['e3', 10], ['e4', 10], ['e5', 8]])

    // The next pass still debits them: they may be returning now.
    await passes()
    expect(lastFrame()).toMatchObject({ youngReserved: 48, startHeadroom: 0 })
    expect(sizes('sparse')).toEqual([])

    // A pass later they are long polls on empty queues and hold nothing back. The CPU is idle.
    await passes()
    expect(lastFrame()).toMatchObject({ youngReserved: 0, pendingStarts: 0, startHeadroom: 48 })
    expect(sizes('sparse')).toEqual([10])
    expect(receives.filter(receive => receive.pending).map(receive => receive.queue))
      .toEqual(['e1', 'e2', 'e3', 'e4', 'e5', 'sparse'])

    // The sparse queue's message runs, and its next receive goes out on the next pass with the polls still out.
    await deliver(receives[5], [message('s1')])
    jobs.get('s1').resolve()
    await jest.advanceTimersByTimeAsync(1)
    await passes()
    expect(sizes('sparse')).toEqual([10, 10])
  })

  it('polls every queue of a batch-one worker within a few passes and repolls a returned queue at once', async () => {
    // The jobBulk shape: --batch-limit 1 --max-concurrent-jobs 250 on four cores.
    const queues = Array.from({ length: 20 }, (_, index) => 'bulk' + index)
    await start(queues, { batchLimit: 1, maxConcurrentJobs: 250 })
    expect(receives).toHaveLength(12)
    await passes()
    expect(receives).toHaveLength(12)
    await passes()
    expect(receives).toHaveLength(20)
    expect(new Set(receives.map(receive => receive.queue)).size).toBe(20)
    expect(receives.every(receive => receive.max === 1)).toBe(true)

    await deliver(receives[0], [message('first')])
    jobs.get('first').resolve()
    await jest.advanceTimersByTimeAsync(1)
    await passes()
    expect(sizes('bulk0')).toEqual([1, 1])
  })

  it('admits nothing while unrelated work holds the host at the line, and resumes on the next pass after', async () => {
    resource.runQueue = 12
    await start(['sparse'])
    await passes(5)
    expect(receives).toEqual([])
    expect(lastFrame()).toMatchObject({ runQueue: 12, startHeadroom: 0, jobsLeft: 0 })

    resource.runQueue = 11
    await passes()
    expect(sizes('sparse')).toEqual([1])
  })

  it.each([
    ['memory', () => { resource.free = 300 }],
    ['latency', () => { resource.latency = 100 }],
    ['load', () => { resource.load = 12 }]
  ])('keeps the %s veto at zero with an idle run queue and nothing active', async (_kind, veto) => {
    veto()
    await start(['hot'])
    await passes(3)
    expect(receives).toEqual([])
    expect(lastFrame()).toMatchObject({ runQueue: 0, targetJobs: 0, startHeadroom: 12, jobsLeft: 0 })
  })

  it('keeps the slot veto: a full worker admits nothing with an idle run queue', async () => {
    for (let index = 0; index < 4; index++) inline.add('a' + index)
    await start(['hot'], { maxConcurrentJobs: 4 })
    await deliver(receives[0], batch('a', 4))
    await passes(3)
    expect(sizes('hot')).toEqual([4])
    expect(lastFrame()).toMatchObject({ allowedJobs: 0, targetJobs: 0, startHeadroom: 12, jobsLeft: 0 })
  })

  it('keeps a fractional memory target below the run-queue headroom', async () => {
    resource.free = 825
    await start(['hot'], { maxConcurrentJobs: 4 })
    expect(sizes('hot')).toEqual([3])
    expect(lastFrame()).toMatchObject({ targetJobs: 3, startHeadroom: 12, jobsLeft: 3 })
  })

  it('admits as 2.3.2 does when the run queue cannot be read, whatever is outstanding', async () => {
    resource.runQueue = undefined
    await start(['a', 'b', 'c'])
    expect(receives.map(receive => [receive.queue, receive.max])).toEqual([['a', 10], ['b', 10], ['c', 10]])
    await deliver(receives[0], batch('x', 10))
    await passes()
    expect(sizes('a')).toEqual([10, 10])
    expect(lastFrame()).toMatchObject({ youngReserved: 20, pendingStarts: 10, startHeadroom: undefined })
    expect(lastFrame().jobsLeft).toBe(lastFrame().targetJobs)
  })

  it.each(['empty', 'error', 'rolled back'])('stops debiting a receive that ends %s', async outcome => {
    await start(['a', 'b', 'c'])
    expect(receives.map(receive => [receive.queue, receive.max])).toEqual([['a', 10], ['b', 2]])
    if (outcome === 'empty') receives[0].resolve({ Messages: [] })
    if (outcome === 'error') receives[0].reject(new Error('Synthetic receive failure'))
    if (outcome === 'rolled back') receives[0].resolve({ Messages: [message('twice'), message('twice')] })
    receives[1].resolve({ Messages: [] })
    await jest.advanceTimersByTimeAsync(1)
    expect(started).toEqual([])

    await passes()
    expect(lastFrame()).toMatchObject({ youngReserved: 0, pendingStarts: 0, startHeadroom: 12 })
    expect(sizes('c')).toEqual([10])
  })

  it('starts the jobs of an old long poll that returns without passing the cap, then debits them', async () => {
    // The stated residual: a poll that was not debited can bring its whole batch at once.
    resource.runQueue = () => running.size
    await start(['quiet', 'hot'])
    expect(receives.map(receive => [receive.queue, receive.max])).toEqual([['quiet', 10], ['hot', 2]])
    await deliver(receives[1], batch('h', 2))
    await passes(2)
    await deliver(receives[2], batch('i', receives[2].max))
    await passes(3)
    expect(running.size).toBe(12)

    await deliver(receives[0], batch('q', 10))
    expect(running.size).toBe(22)
    await passes()
    expect(lastFrame()).toMatchObject({ runQueue: 22, pendingStarts: 10, jobsLeft: 0 })
    expect(sizes('hot')).toEqual([2, receives[2].max])
  })
})
