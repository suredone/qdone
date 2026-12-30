import { jest } from '@jest/globals'
import { RequestThrottled, QueueDoesNotExist } from '@aws-sdk/client-sqs'
import Redis from 'ioredis-mock'
import { enqueueBatch, EnqueueAcceptanceError } from '../index.js'
import { resetCache } from '../src/cache.js'
import { getCacheKey, getDeduplicationId } from '../src/dedup.js'
import { ExponentialBackoff } from '../src/exponentialBackoff.js'
import { qrlCacheClear } from '../src/qrlCache.js'
import { setSQSClient } from '../src/sqs.js'

const jobs = n => Array.from({ length: n }, (_, i) => ({ queue: 'jobs', command: 'sample-' + i }))
const key = id => getCacheKey(getDeduplicationId('sample-' + id, opt), opt)
const respond = (...failed) => ({ Entries }) => ({
  Successful: Entries.filter(entry => !failed.includes(entry.Id)).map(({ Id }) => ({ Id, MessageId: 'm-' + Id })).reverse(),
  Failed: failed.map(Id => ({ Id, Code: 'InternalError', SenderFault: false })),
  $metadata: { attempts: 1, httpStatusCode: 200 }
})
const submitted = () => calls.map(({ Entries }) => Entries.map(({ Id }) => Id))
const statuses = error => {
  expect(error).toBeInstanceOf(EnqueueAcceptanceError)
  return error.outcomes.map(row => row.status)
}
const throttle = attempts => new RequestThrottled({ $metadata: { attempts, httpStatusCode: 400 } })
let opt, send, delay, calls, redis
beforeEach(async () => {
  qrlCacheClear()
  redis = new Redis()
  await redis.flushdb()
  opt = {
    cacheUri: 'redis://unused.invalid',
    cachePrefix: 'test:',
    Redis: function Memory () { return redis },
    externalDedup: true,
    dedupProtocol: 'owner-v1',
    sendRetries: 3
  }
  calls = []
  send = jest.fn(respond())
  delay = jest.spyOn(ExponentialBackoff.prototype, 'delay').mockResolvedValue()
  let lookups = 0
  setSQSClient({
    async send ({ input, constructor: { name } }) {
      if (name === 'GetQueueUrlCommand') return { QueueUrl: 'https://fixture.invalid/' + ++lookups + '/' + input.QueueName }
      calls.push({ ...input, Entries: [...input.Entries] })
      return send(input)
    }
  })
})
afterEach(async () => {
  jest.restoreAllMocks()
  await resetCache()
})

test.each([[true, false], [false, false], [true, true], [false, true]])(
  'retry only original 22 and 23 then 23, external dedup %s FIFO %s', async (externalDedup, fifo) => {
    const pairs = jobs(31).map((pair, i) => ({ ...pair, messageOptions: fifo ? { groupId: 'g-' + i } : { delay: 20 } }))
    send.mockImplementationOnce(respond()).mockImplementationOnce(respond())
      .mockImplementationOnce(respond('23', '22')).mockImplementationOnce(respond('23'))
    const result = await enqueueBatch(pairs, { ...opt, externalDedup, fifo })
    expect(result.numFlushed).toBe(31)
    expect(result.results.map(row => row.MessageId)).toEqual(pairs.map((_, i) => 'm-' + i))
    expect(submitted().slice(3)).toEqual([['22', '23'], ['23'], ['30']])
    expect(delay.mock.calls).toEqual([[1], [2]])
    expect(calls[3].Entries[0]).toBe(calls[2].Entries[2])
    expect(calls[3].Entries[1]).toBe(calls[2].Entries[3])
    expect(calls[4].Entries[0]).toBe(calls[2].Entries[3])
    if (externalDedup) {
      expect(await redis.get(key(23))).toMatch(/:accepted:m-23$/)
      expect(await redis.dbsize()).toBe(31)
    } else expect(await redis.dbsize()).toBe(0)
  })

test('one total budget includes request errors and entry failures', async () => {
  send.mockRejectedValueOnce(throttle(1)).mockImplementation(respond('1'))
  const error = await enqueueBatch(jobs(2), opt).catch(e => e)
  expect(submitted()).toEqual([['0', '1'], ['0', '1'], ['1']])
  expect(delay.mock.calls).toEqual([[1], [2]])
  expect(statuses(error)).toEqual(['accepted', 'rejected'])
  expect(error.results.map(row => row.Id)).toEqual(['0'])
  expect(await redis.get(key(0))).toMatch(/:accepted:m-0$/)
  expect(await redis.exists(key(1))).toBe(0)
})

test('queue recreation uses the unresolved subset and keeps the prepared identity', async () => {
  send.mockImplementationOnce(respond('1'))
    .mockRejectedValueOnce(new QueueDoesNotExist({ $metadata: { attempts: 1, httpStatusCode: 400 } }))
  const result = await enqueueBatch(jobs(2), { ...opt, fifo: true })
  expect(result.numFlushed).toBe(2)
  expect(submitted()).toEqual([['0', '1'], ['1'], ['1']])
  expect(calls[0].QueueUrl).not.toBe(calls[2].QueueUrl)
  expect(calls[2].Entries[0]).toBe(calls[0].Entries[1])
})

test.each([new Error('lost'), throttle(2)])('a later transport failure cannot erase accepted rows', async error => {
  send.mockImplementationOnce(respond('1', '2')).mockImplementationOnce(respond('2')).mockRejectedValueOnce(error)
  const outcome = await enqueueBatch(jobs(3), opt).catch(e => e)
  expect(statuses(outcome)).toEqual(['accepted', 'accepted', 'unknown'])
  expect(outcome.results.map(row => row.MessageId)).toEqual(['m-0', 'm-1'])
  expect(submitted()).toEqual([['0', '1', '2'], ['1', '2'], ['2']])
  expect(await redis.get(key(2))).toMatch(/:pending:$/)
  expect(await redis.get(key(1))).toMatch(/:accepted:m-1$/)
})

test('sender errors stay terminal while unrelated retries finish', async () => {
  send.mockImplementationOnce(input => {
    const result = respond('0', '1')(input)
    result.Failed[0].SenderFault = true
    return result
  })
  const error = await enqueueBatch(jobs(3), opt).catch(e => e)
  expect(submitted()).toEqual([['0', '1', '2'], ['1']])
  expect(statuses(error)).toEqual(['rejected', 'accepted', 'accepted'])
  expect(error.results.map(row => row.Id)).toEqual(['1', '2'])
})

test('the effective FIFO group blocks inversion even when groupIdPerMessage is requested', async () => {
  const pairs = jobs(3)
  pairs[2].messageOptions = { groupId: 'independent' }
  send.mockImplementationOnce(respond('0', '2'))
  const error = await enqueueBatch(pairs, { ...opt, fifo: true, groupIdPerMessage: true }).catch(e => e)
  expect(submitted()).toEqual([['0', '1', '2'], ['2']])
  expect(statuses(error)).toEqual(['rejected', 'accepted', 'accepted'])
})

test('a later mixed result cannot reorder a previously rejected group', async () => {
  send.mockImplementationOnce(respond('0', '1')).mockImplementationOnce(respond('0'))
  const error = await enqueueBatch(jobs(2), { ...opt, fifo: true }).catch(e => e)
  expect(submitted()).toEqual([['0', '1'], ['0', '1']])
  expect(statuses(error)).toEqual(['rejected', 'accepted'])
})

test.each([
  ['missing metadata', res => { delete res.$metadata }],
  ['multiple attempts', res => { res.$metadata.attempts = 2 }],
  ['unexpected HTTP status', res => { res.$metadata.httpStatusCode = 500 }],
  ['missing SenderFault', res => { delete res.Failed[0].SenderFault }],
  ['string SenderFault', res => { res.Failed[0].SenderFault = 'false' }],
  ['missing row', res => { res.Successful = [] }],
  ['conflict', res => { res.Successful.push({ Id: '0', MessageId: 'other' }) }],
  ['foreign id', res => { res.Failed.push({ ...res.Failed[0], Id: 'other' }) }]
])('no retry or release for %s', async (name, corrupt) => {
  send.mockImplementationOnce(input => {
    const reply = respond('0')(input)
    corrupt(reply)
    return reply
  })
  const error = await enqueueBatch(jobs(2), opt).catch(e => e)
  expect(statuses(error)[0]).toBe('unknown')
  expect(await redis.get(key(0))).toMatch(/:pending:$/)
  expect(submitted()).toEqual([['0', '1']])
  expect(delay).not.toHaveBeenCalled()
})

test('legacy numeric keys never authorize a subset retry', async () => {
  delete opt.dedupProtocol
  send.mockImplementationOnce(respond('1'))
  const error = await enqueueBatch(jobs(2), opt).catch(e => e)
  expect(statuses(error)).toEqual(['accepted', 'rejected'])
  expect(await redis.get(key(1))).toBe('1')
  expect(send).toHaveBeenCalledTimes(1)
})

test('an expired owner cannot suppress recovery of independent rejected entries', async () => {
  send.mockImplementationOnce(respond('1', '2'))
  delay.mockImplementationOnce(async () => {
    await redis.set(key(1), 'owner-v1:' + 'b'.repeat(32) + ':0:accepted:new', 'EX', 20)
  })
  const error = await enqueueBatch(jobs(3), opt).catch(e => e)
  expect(submitted()).toEqual([['0', '1', '2'], ['2']])
  expect(statuses(error)).toEqual(['accepted', 'rejected', 'accepted'])
  expect(await redis.get(key(1))).toMatch(/:accepted:new$/)
})

test('same-invocation aliases follow their original owner across retries', async () => {
  const pairs = jobs(2)
  pairs.push({ ...pairs[1], queue: 'elsewhere' })
  send.mockImplementationOnce(respond('1'))
  const result = await enqueueBatch(pairs, opt)
  expect(submitted()).toEqual([['0', '1'], ['1']])
  expect(result.results[2]).toMatchObject({ Id: '2', MessageId: 'm-1', Deduplicated: 'confirmed' })
})

test('retry exhaustion stops later chunks, keeps accepted inputs and releases only definitive rejections', async () => {
  send.mockImplementation(respond('9'))
  const error = await enqueueBatch(jobs(11), opt).catch(e => e)
  expect(statuses(error)).toEqual([...Array(9).fill('accepted'), 'rejected', 'notAttempted'])
  expect(submitted().slice(1)).toEqual([['9'], ['9']])
  expect(error.numFlushed).toBe(9)
  expect(await redis.exists(key(9))).toBe(0)
  expect(await redis.exists(key(10))).toBe(0)
})

test('a stale owner cannot revoke newer ownership or authorize retries past it in the same group', async () => {
  send.mockImplementationOnce(respond('0', '1', '2')).mockRejectedValueOnce(new Error('lost'))
  delay.mockImplementationOnce(async () => {
    await redis.set(key(0), 'owner-v1:' + 'c'.repeat(32) + ':0:accepted:replacement', 'EX', 30)
  })
  const pairs = jobs(3)
  pairs[2].messageOptions = { groupId: 'other' }
  const error = await enqueueBatch(pairs, { ...opt, fifo: true }).catch(e => e)
  expect(submitted()).toEqual([['0', '1', '2'], ['2']])
  expect(statuses(error)).toEqual(['rejected', 'rejected', 'unknown'])
  expect(await redis.get(key(0))).toMatch(/:accepted:replacement$/)
  expect(await redis.exists(key(1))).toBe(0)
  expect(await redis.get(key(2))).toMatch(/:pending:$/)
})

test('a permanent failure cannot be overtaken by a retry in the same group', async () => {
  send.mockImplementationOnce(input => {
    const result = respond('0', '1')(input)
    result.Failed[0].SenderFault = true
    return result
  })
  const error = await enqueueBatch(jobs(2), { ...opt, fifo: true }).catch(e => e)
  expect(statuses(error)).toEqual(['rejected', 'rejected'])
  expect(delay).not.toHaveBeenCalled()
})

test('a short retry reply retains earlier confirmations and unconfirmed keys', async () => {
  send.mockImplementationOnce(respond('1', '2')).mockResolvedValueOnce({
    Successful: [{ Id: '2', MessageId: 'm-2' }], $metadata: { attempts: 1 }
  })
  const error = await enqueueBatch(jobs(3), opt).catch(e => e)
  expect(statuses(error)).toEqual(['accepted', 'unknown', 'accepted'])
  expect(error.protocolFailure).toBe(true)
  expect(error.results.map(row => row.Id)).toEqual(['0', '2'])
  expect(await redis.get(key(1))).toMatch(/:pending:$/)
  expect(delay).toHaveBeenCalledTimes(1)
})

test.each([0, 1])('legacy FIFO defers same-group followers after failed claim %s', async failed => {
  const legacy = { ...opt, fifo: true, dedupProtocol: 'legacy' }
  const evaluate = redis.eval.bind(redis)
  redis.eval = (...args) => {
    if (args[2] === key(failed)) throw new Error('unavailable')
    return evaluate(...args)
  }
  const pairs = jobs(4)
  pairs[3].messageOptions = { groupId: 'independent' }
  const error = await enqueueBatch(pairs, legacy).catch(e => e)
  const first = failed === 1 ? ['0', '3'] : ['3']
  expect(statuses(error)).toEqual(failed === 1
    ? ['accepted', 'unknown', 'notAttempted', 'accepted']
    : ['unknown', 'notAttempted', 'notAttempted', 'accepted'])
  expect(error.results.map(row => row.MessageId)).toEqual(first.map(id => 'm-' + id))
  expect(submitted()).toEqual([first])
  expect(await redis.exists(key(1))).toBe(0)
  expect(await redis.exists(key(2))).toBe(0)
  redis.eval = evaluate
  const recovered = await enqueueBatch(pairs, legacy)
  expect(recovered.numFlushed).toBe(4)
  expect(submitted()).toEqual([first, failed === 1 ? ['1', '2'] : ['0', '1', '2']])
  expect(recovered.results[3].Deduplicated).toBe('legacy')
})

test('a delayed legacy claim cannot authorize a stale send or reserve a later follower', async () => {
  const evaluate = redis.eval.bind(redis)
  const claims = []
  redis.eval = async (...args) => {
    const result = await evaluate(...args)
    if (result[0] === 'claimed') {
      claims.push(args[2])
      if (claims.length === 1) await new Promise(resolve => setTimeout(resolve, 1050))
    }
    return result
  }
  const error = await enqueueBatch(jobs(3), { ...opt, fifo: true, dedupProtocol: 'legacy', dedupPeriod: 1 }).catch(e => e)
  expect(statuses(error)).toEqual(['rejected', 'rejected', 'notAttempted'])
  expect(claims).toEqual([key(0)])
  expect(send).not.toHaveBeenCalled()
})
