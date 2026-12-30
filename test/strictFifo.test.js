/* eslint-env jest */
import { jest } from '@jest/globals'
import { getOptionsWithDefaults } from '../src/defaults.js'
import { JobExecutor } from '../src/scheduler/jobExecutor.js'
import { setSQSClient } from '../src/sqs.js'

const tick = () => new Promise(resolve => setImmediate(resolve))
const msg = (body, id = body) => ({
  Body: body,
  MessageId: id,
  ReceiptHandle: 'handle-' + id,
  Attributes: { MessageGroupId: body[0] }
})
const ready = () => ({ status: 'ready', commit: async () => true })
let executors
let deletes
let lost
function start (strictFifo, options = {}) {
  const executor = new JobExecutor(getOptionsWithDefaults({ prefix: '', disableLog: true, killAfter: 3600, strictFifo, ...options }))
  executors.push(executor)
  return executor
}
const run = (executor, messages, callback, lane = 'work.fifo') =>
  executor.executeJobs(messages, callback, lane, 'mock://' + lane)
beforeEach(() => {
  executors = []
  deletes = []
  lost = false
  setSQSClient({
    send: async command => {
      if (command.constructor.name === 'ChangeMessageVisibilityCommand') return {}
      if (command.constructor.name !== 'DeleteMessageBatchCommand') throw new Error('unexpected command')
      deletes.push(...command.input.Entries.map(x => x.ReceiptHandle))
      if (lost) throw new Error('lost reply')
      return { Successful: command.input.Entries.map(({ Id }) => ({ Id })) }
    }
  })
})
afterEach(() => {
  for (const executor of executors) clearTimeout(executor.maintainVisibilityTimeout)
})

test('a failed first callback stops only its own group and never deletes the remaining receipts', async () => {
  const callback = jest.fn(async (_, body) => {
    if (body === 'a1') throw new Error('unknown effect')
  })
  const claim = jest.fn(ready)
  const executor = start(claim)
  await run(executor, ['a1', 'a2', 'b1', 'a3', 'b2'].map(id => msg(id)), callback)
  await executor.shutdown()
  expect(callback.mock.calls.map(args => args[1])).toEqual(['a1', 'b1', 'b2'])
  expect(claim).toHaveBeenCalledTimes(3)
  expect(deletes.sort()).toEqual(['handle-b1', 'handle-b2'])
  expect(executor.stats).toMatchObject({ jobsFailed: 1, jobsSucceeded: 2, jobsSkipped: 2 })
  expect(executor.shutdownStatus()).toMatchObject({ activeJobs: 0, runningJobs: 0, waitingJobs: 0, trackedJobs: 0 })
})

test.each([
  ['missing decision', () => undefined],
  ['busy predecessor', () => ({ status: 'blocked' })],
  ['invalid claim', () => ({ status: 'ready' })],
  ['recorder down', () => { throw new Error('recorder unavailable') }]
])('%s holds the group before an effect starts', async (_, claim) => {
  const callback = jest.fn()
  const executor = start(claim)
  await run(executor, [msg('a1'), msg('a2')], callback)
  await executor.shutdown()
  expect(callback).not.toHaveBeenCalled()
  expect(deletes).toEqual([])
  expect(executor.stats.jobsSkipped).toBe(2)
})

test.each([false, undefined, 'yes', new Error('lost commit')])('only a confirmed commit releases the group (%p)', async outcome => {
  const commit = jest.fn(async () => {
    if (outcome instanceof Error) throw outcome
    return outcome
  })
  const executor = start(() => ({ status: 'ready', commit }))
  const callback = jest.fn(async () => 'proof')
  await run(executor, [msg('a1'), msg('a2')], callback)
  await executor.shutdown()
  expect(callback).toHaveBeenCalledTimes(1)
  expect(commit).toHaveBeenCalledWith('proof')
  expect(deletes).toEqual([])
})

test('a new worker reconciles a lost delete on the retry lane without repeating the effect', async () => {
  const committed = new Set()
  const callback = jest.fn(async (_, payload) => payload)
  const claim = jest.fn(({ payload }) => {
    if (committed.has(payload)) return { status: 'completed' }
    if (payload === 'a2' && !committed.has('a1')) return { status: 'blocked' }
    return { status: 'ready', commit: async result => !!committed.add(result) }
  })
  const early = start(claim)
  await run(early, [msg('a2')], callback)
  await early.shutdown()
  expect(deletes).toEqual([])
  const original = start(claim)
  lost = true
  await run(original, [msg('a1')], callback)
  await original.shutdown()
  lost = false
  const successor = start(claim)
  await run(successor, [msg('a1', 'retry'), msg('a2', 'later')], callback, 'work_failed.fifo')
  await successor.shutdown()
  expect(callback.mock.calls.map(args => args[1])).toEqual(['a1', 'a2'])
  expect(deletes).toEqual(['handle-a1', 'handle-retry', 'handle-later'])
  expect(claim).toHaveBeenCalledWith(expect.objectContaining({ queueName: 'work_failed.fifo', messageId: 'retry', messageGroupId: 'a' }))
  expect(successor.shutdownStatus().reconciledEffects).toBe(1)
})

test('shutdown tracks an unresolved commit and a concurrent batch cannot overtake it', async () => {
  let finish
  const held = new Promise(resolve => { finish = resolve })
  const executor = start(({ payload }) => payload === 'a1' ? { status: 'ready', commit: () => held } : ready())
  const callback = jest.fn()
  const first = run(executor, [msg('a1')], callback)
  const next = run(executor, [msg('a2'), msg('b1')], callback)
  await tick()
  let done = false
  const shutdown = executor.shutdown().then(() => { done = true })
  await tick()
  expect(done).toBe(false)
  expect(callback.mock.calls.map(args => args[1]).sort()).toEqual(['a1', 'b1'])
  finish(false)
  await Promise.all([first, next, shutdown])
  expect(deletes).toEqual(['handle-b1'])
  expect(executor.shutdownStatus()).toMatchObject({ trackedJobs: 0, trackedBatches: 0 })
})

test('a missing group and a receipt lost during an async claim fail closed', async () => {
  let release
  const claim = new Promise(resolve => { release = resolve })
  const executor = start(() => claim)
  const callback = jest.fn()
  const task = run(executor, [msg('a1'), msg('a2'), { ...msg('missing'), Attributes: {} }], callback)
  await tick()
  expect(executor.abandonUnenteredReceipt(executor.jobsByMessageId.a1, 'handle-a1', 'MessageNotInflight')).toBe(true)
  release(ready())
  await task
  await executor.shutdown()
  expect(callback).not.toHaveBeenCalled()
  expect(deletes).toEqual([])
  expect(executor.stats).toMatchObject({ activeJobs: 0, jobsSkipped: 3, runningJobs: 0, waitingJobs: 0 })
})

test('standard queues do not use FIFO permissions and invalid configuration is refused', async () => {
  const claim = jest.fn()
  const executor = start(claim)
  await run(executor, [msg('a1')], async () => {}, 'work')
  await executor.shutdown()
  expect(claim).not.toHaveBeenCalled()
  expect(deletes).toEqual(['handle-a1'])
  expect(() => getOptionsWithDefaults({ strictFifo: true })).toThrow('strictFifo')
})

test('an overlapping receive cannot bypass a thrown callback in its own group', async () => {
  const executor = start(ready)
  const callback = jest.fn(async () => { throw new Error('lost response') })
  await Promise.all([run(executor, [msg('a1')], callback), run(executor, [msg('a2')], callback)])
  await executor.shutdown()
  expect(callback).toHaveBeenCalledTimes(1)
  expect(executor.shutdownStatus().heldReceipts).toBe(1)
  expect(deletes).toEqual([])
})

test('a lost commit reply must reconcile through stable application identity on a dead-letter lane', async () => {
  const effects = []
  const claim = ({ payload }) => {
    if (effects.includes(payload)) return { status: 'completed' }
    if (payload === 'a2' && !effects.includes('a1')) return { status: 'blocked' }
    return {
      status: 'ready',
      commit: async result => {
        effects.push(result)
        if (result === 'a1') throw new Error('commit reply lost')
        return true
      }
    }
  }
  const callback = jest.fn(async (_, body) => body)
  const first = start(claim)
  await run(first, [msg('a1'), msg('a2')], callback)
  await first.shutdown()
  expect(deletes).toEqual([])
  expect(effects).toEqual(['a1'])
  const dead = start(claim)
  await run(dead, [msg('a1', 'redriven'), msg('a2', 'next')], callback, 'work_dead.fifo')
  await dead.shutdown()
  expect(effects).toEqual(['a1', 'a2'])
  expect(callback).toHaveBeenCalledTimes(2)
  expect(deletes).toEqual(['handle-redriven', 'handle-next'])
})

test('a terminated child cannot confirm its effect or admit a follower', async () => {
  const commit = jest.fn(async () => true)
  const executor = start(() => ({ status: 'ready', commit }))
  const callback = jest.fn(async () => { executor.jobsByMessageId.a1.killed = true })
  await run(executor, [msg('a1'), msg('a2')], callback)
  await executor.shutdown()
  expect(callback).toHaveBeenCalledTimes(1)
  expect(commit).not.toHaveBeenCalled()
  expect(deletes).toEqual([])
})

test('a finished child releases its PID while a commit is pending and a lost lease holds the group', async () => {
  let release
  const gate = new Promise(resolve => { release = resolve })
  const commit = jest.fn(() => gate)
  const executor = start(() => ({ status: 'ready', commit }))
  const callback = jest.fn(async (_, body, attrs) => attrs.registerPid(987654321))
  const task = run(executor, [msg('a1'), msg('a2')], callback)
  await tick()
  const job = executor.jobsByMessageId.a1
  expect(job.pid).toBeUndefined()
  expect(job.executionMode).toBe('inline')
  expect(commit).toHaveBeenCalledTimes(1)
  job.visibilityLost = true
  release(true)
  await task
  await executor.shutdown()
  expect(deletes).toEqual([])
  expect(callback).toHaveBeenCalledTimes(1)
})

test.each([
  ['missing handle', { ReceiptHandle: ' ' }],
  ['blank ID', { MessageId: '' }],
  ['invalid group', { Attributes: { MessageGroupId: ' ' } }]
])('%s cannot reserve or start an effect', async (_, fields) => {
  const claim = jest.fn(ready)
  const executor = start(claim)
  await run(executor, [{ ...msg('a1'), ...fields }], jest.fn())
  await executor.shutdown()
  expect(claim).not.toHaveBeenCalled()
  expect(deletes).toEqual([])
})

test('capture a single decision and commit method before the visibility await', async () => {
  const decision = { status: 'ready', commit: jest.fn(() => false) }
  const executor = start(() => decision)
  const prepare = executor.setRunningVisibilityTimeout.bind(executor)
  executor.setRunningVisibilityTimeout = async job => {
    decision.status = 'completed'
    decision.commit = async () => true
    return prepare(job)
  }
  const callback = jest.fn()
  await run(executor, [msg('a1'), msg('a2')], callback)
  await executor.shutdown()
  expect(callback).toHaveBeenCalledTimes(1)
  expect(deletes).toEqual([])
})

test('a broken decision or callback rejection cannot strand waiting receipts during logging', async () => {
  const log = jest.spyOn(console, 'log').mockImplementation(() => {})
  try {
    const executor = start(({ payload }) => payload === 'a1'
      ? { get status () { throw new Error('unreadable') } }
      : ready(), { disableLog: false })
    const callback = jest.fn().mockRejectedValue(null)
    await run(executor, ['a1', 'a2', 'b1', 'b2'].map(id => msg(id)), callback)
    await executor.shutdown()
    expect(callback).toHaveBeenCalledTimes(1)
    expect(deletes).toEqual([])
    expect(executor.shutdownStatus()).toMatchObject({ waitingJobs: 0, trackedJobs: 0 })
  } finally {
    log.mockRestore()
  }
})
