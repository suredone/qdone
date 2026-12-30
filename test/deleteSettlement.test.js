/* eslint-env jest */
import { jest } from '@jest/globals'
import { createHash } from 'node:crypto'
import { resetCache, shutdownCache } from '../src/cache.js'
import { getOptionsWithDefaults } from '../src/defaults.js'
import { JobExecutor } from '../src/scheduler/jobExecutor.js'
import { setSQSClient } from '../src/sqs.js'

const message = id => ({
  MessageId: String(id),
  ReceiptHandle: 'handle-' + id,
  Body: 'private-body',
  MessageAttributes: { QdoneDeduplicationId: { StringValue: 'key-' + id } }
})
const ack = Id => ({ Id: String(Id) })
const rejected = Id => ({ ...ack(Id), Code: 'InternalError', SenderFault: false })
// Both direct key removal and an atomic ownership check must use the requested key.
class Redis {
  del (key) { return removed(key) }
  eval (script, count, key) { return removed(key) }
  async quit () {}
}
const options = onDeleteResult => getOptionsWithDefaults({
  prefix: '', killAfter: 3600, disableLog: true, cacheUri: 'redis://synthetic.invalid', cachePrefix: 'test:', Redis, onDeleteResult
})
let executor
let removed
let send
let notify
const start = async (reply, count = 3, observer = jest.fn()) => {
  notify = observer
  send = jest.fn(reply)
  setSQSClient({
    send: command => {
      if (command.constructor.name !== 'DeleteMessageBatchCommand') throw new Error('unexpected SQS call')
      return send(command)
    }
  })
  const opt = options(observer)
  executor = new JobExecutor(opt)
  await executor.executeJobs(Array.from({ length: count }, (_, i) => message(i)), async () => {}, 'work', 'mock://work')
}
beforeEach(async () => {
  await resetCache()
  removed = jest.fn(async () => 1)
})
afterEach(async () => {
  clearTimeout(executor?.maintainVisibilityTimeout)
  jest.restoreAllMocks()
  await shutdownCache()
})

test.each([
  ['partial', { Successful: [ack(1)], Failed: [rejected(0)] }, ['rejected', 'confirmed', 'unknown']],
  ['conflict', { Successful: [ack(0), ack(1), ack(1), ack(9)], Failed: [rejected(0), rejected(2)] }, ['unknown', 'unknown', 'rejected']],
  ['malformed', { Successful: [null, ack(1)], Failed: [ack(0), rejected(2), rejected(2)] }, ['unknown', 'confirmed', 'unknown']],
  ['contradictory success', { Successful: [rejected(0), ack(1), { ...ack(2), SenderFault: false }] }, ['unknown', 'confirmed', 'unknown']],
  ['unsuccessful transport', { Successful: [ack(0)], Failed: [rejected(1)], $metadata: { httpStatusCode: 503 } }, ['unknown', 'unknown', 'unknown']],
  ['invalid array', { Successful: [ack(0)], Failed: {} }, ['unknown', 'unknown', 'unknown']],
  ['SDK retries', { Successful: [ack(1)], Failed: [rejected(2)], $metadata: { attempts: 2 } }, ['unknown', 'confirmed', 'unknown']],
  ['empty reply', undefined, ['unknown', 'unknown', 'unknown']]
])('%s settles by ID before shutdown', async (_, response, expected) => {
  await start(async () => response)
  await executor.shutdown()
  const results = notify.mock.calls.map(([outcome]) => outcome)
  expect(results.map(row => row.status)).toEqual(expected)
  expect(results[1]).toMatchObject({ queueName: 'work', messageId: '1', delivery: createHash('sha256').update('handle-1').digest('hex').slice(0, 32) })
  expect(JSON.stringify(results)).not.toMatch(/handle-|private-body|key-/)
  expect(removed.mock.calls.map(([key]) => key)).toEqual(expected.flatMap((value, i) => value === 'confirmed' ? ['test:dedup:key-' + i] : []))
  const count = status => expected.filter(x => x === status).length
  expect(executor.shutdownStatus()).toMatchObject({
    pendingDeletes: 0, confirmedDeletes: count('confirmed'), rejectedDeletes: count('rejected'), unknownDeletes: count('unknown')
  })
  expect(executor.stats.jobsDeleted).toBe(count('confirmed'))
  expect(send).toHaveBeenCalledTimes(1)
})

test('a lost response never clears ownership or prevents later deletes', async () => {
  await start(async ({ input }) => {
    if (input.Entries.length === 10) throw new Error('private transport detail')
    return { Successful: input.Entries.map(({ Id }) => ({ Id })) }
  }, 11)
  await executor.shutdown()
  expect(send).toHaveBeenCalledTimes(2)
  expect(notify).toHaveBeenCalledTimes(11)
  expect(removed.mock.calls).toEqual([['test:dedup:key-10']])
  expect(executor.shutdownStatus()).toMatchObject({ unknownDeletes: 10, confirmedDeletes: 1, rejectedDeletes: 0, pendingDeletes: 0 })
})

test('overlapping cleanup cannot hide pending delete or handoff', async () => {
  let release
  const held = new Promise(resolve => { release = resolve })
  await start(async () => ({ Successful: [ack(0)] }), 1, () => held)
  const first = executor.maintainVisibility()
  await new Promise(resolve => setImmediate(resolve))
  await executor.maintainVisibility()
  expect(executor.shutdownStatus()).toMatchObject({ pendingDeletes: 1, confirmedDeletes: 1 })
  let done = false
  const shutdown = executor.shutdown().then(() => { done = true })
  await new Promise(resolve => setImmediate(resolve))
  expect(done).toBe(false)
  release()
  await Promise.all([first, shutdown])
  expect(executor.shutdownStatus().pendingDeletes).toBe(0)
  expect(send).toHaveBeenCalledTimes(1)
})

test('failed handoff is visible at shutdown without leaking the error or skipping sibling cleanup', async () => {
  await start(async () => ({ Successful: [ack(0), ack(1)] }), 2, jest.fn().mockRejectedValueOnce(new Error('private detail')))
  await executor.maintainVisibility()
  expect(removed).toHaveBeenCalledTimes(2)
  expect(notify).toHaveBeenCalledTimes(2)
  expect(executor.shutdownStatus().deleteHandoffFailures).toBe(1)
  await expect(executor.shutdown()).rejects.toThrow(/handoff/)
  expect(send).toHaveBeenCalledTimes(1)
})

test('a failed callback keeps the receipt with the broker and redelivery uses the fresh handle', async () => {
  const reports = []
  const send = jest.fn(async () => ({ Successful: [ack(1)] }))
  setSQSClient({ send })
  executor = new JobExecutor(options(outcome => reports.push(outcome)))
  const callback = jest.fn().mockRejectedValueOnce(new Error('failure'))
  await executor.executeJobs([message(1)], callback, 'work', 'mock://work')
  await executor.maintainVisibility()
  expect(send).not.toHaveBeenCalled()
  const redelivery = { ...message(1), ReceiptHandle: 'fresh' }
  await executor.executeJobs([redelivery], callback, 'work', 'mock://work')
  await executor.shutdown()
  expect(send.mock.calls[0][0].input.Entries).toEqual([{ Id: '1', ReceiptHandle: 'fresh' }])
  expect(reports).toEqual([{ queueName: 'work', messageId: '1', delivery: createHash('sha256').update('fresh').digest('hex').slice(0, 32), status: 'confirmed' }])
})

test('a cleanup failure drains every started sibling and still handles the next batch', async () => {
  await start(async ({ input }) => ({ Successful: input.Entries.map(({ Id }) => ({ Id })) }), 11)
  let release
  const held = new Promise(resolve => { release = resolve })
  removed.mockRejectedValueOnce(new Error('cleanup')).mockReturnValueOnce(held)
  const shutdown = executor.shutdown().catch(error => error)
  await new Promise(resolve => setImmediate(resolve))
  expect(executor.shutdownStatus().pendingDeletes).toBe(11)
  expect(removed).toHaveBeenCalledTimes(10)
  release()
  expect(await shutdown).toBeInstanceOf(AggregateError)
  expect(send).toHaveBeenCalledTimes(2)
  expect(removed).toHaveBeenCalledTimes(11)
  expect(notify).toHaveBeenCalledTimes(11)
  expect(executor.shutdownStatus()).toMatchObject({ pendingDeletes: 0, confirmedDeletes: 11 })
})

test('invalid recorder is rejected before processing', () => {
  expect(() => options(true)).toThrow('onDeleteResult')
})

test('a missing request ID cannot match a missing reply ID', async () => {
  const reports = []
  setSQSClient({ send: async () => ({ Successful: [{}] }) })
  executor = new JobExecutor(options(outcome => reports.push(outcome)))
  await executor.executeJobs([{ ...message(1), MessageId: undefined }], async () => {}, 'work', 'mock://work')
  await executor.shutdown()
  expect(reports[0].status).toBe('unknown')
  expect(removed).not.toHaveBeenCalled()
  expect(executor.shutdownStatus()).toMatchObject({ confirmedDeletes: 0, unknownDeletes: 1 })
})
