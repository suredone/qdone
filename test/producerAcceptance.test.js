import { jest } from '@jest/globals'
import { inspect } from 'node:util'
import { RequestThrottled } from '@aws-sdk/client-sqs'
import Redis from 'ioredis-mock'
import { enqueue, enqueueBatch, EnqueueAcceptanceError } from '../index.js'
import { resetCache } from '../src/cache.js'
import { getCacheKey, getDeduplicationId } from '../src/dedup.js'
import { ExponentialBackoff } from '../src/exponentialBackoff.js'
import { qrlCacheClear } from '../src/qrlCache.js'
import { setSQSClient } from '../src/sqs.js'

const jobs = (...commands) => commands.map(command => ({ command, queue: 'jobs' }))
const success = ({ Entries }) => ({
  Successful: Entries.map(({ Id }) => ({ Id, MessageId: 'm-' + Id })),
  $metadata: { attempts: 1 }
})
const failed = (Id = '0') => ({ Id, Code: 'InvalidParameterValue', SenderFault: true })
const refusal = () => ({ Failed: [failed()], $metadata: { attempts: 1 } })
const statuses = error => {
  expect(error).toBeInstanceOf(EnqueueAcceptanceError)
  return error.outcomes.map(row => row.status)
}
const key = command => getCacheKey(getDeduplicationId(command, opt), opt)

let redis, opt, send, delay
beforeEach(async () => {
  qrlCacheClear()
  redis = new Redis()
  await redis.flushdb()
  opt = {
    externalDedup: true,
    dedupProtocol: 'owner-v1',
    cacheUri: 'redis://unused.invalid',
    cachePrefix: 'test:',
    Redis: function Memory () { return redis },
    sendRetries: 3
  }
  delay = jest.spyOn(ExponentialBackoff.prototype, 'delay').mockResolvedValue()
  send = jest.fn(success)
  setSQSClient({
    async send ({ input, constructor: { name } }) {
      if (name === 'GetQueueUrlCommand') return { QueueUrl: 'https://fixture.invalid/' + input.QueueName }
      return send(input)
    }
  })
})

afterEach(async () => {
  jest.restoreAllMocks()
  await resetCache()
})

test('a failed peer cannot strand an already claimed legacy tail', async () => {
  delete opt.dedupProtocol
  let enter, release
  const started = new Promise(resolve => { enter = resolve })
  const paused = new Promise(resolve => { release = resolve })
  const evaluate = redis.eval.bind(redis)
  redis.eval = async (...args) => {
    const result = await evaluate(...args)
    if (args[2] === key('slow') && result[0] === 'claimed') {
      enter()
      await paused
    }
    return result
  }
  send.mockImplementationOnce(async () => {
    await started
    setImmediate(release)
    return refusal()
  })
  const second = { command: 'slow', queue: 'second' }
  const error = await enqueueBatch([...jobs('first'), second], opt).catch(e => e)
  expect(statuses(error)).toEqual(['rejected', 'accepted'])
  expect(error.results).toEqual([expect.objectContaining({ Id: '1', MessageId: 'm-1' })])
  expect((await enqueueBatch([second], opt)).results[0].Deduplicated).toBe('legacy')
  expect(send.mock.calls.map(([input]) => input.Entries[0].MessageBody)).toEqual(['first', 'slow'])
})

test('a legacy cache error does not strand independent claimed siblings', async () => {
  delete opt.dedupProtocol
  const evaluate = redis.eval.bind(redis)
  redis.eval = (...args) => {
    if (args[2] === key('broken')) throw new Error('unavailable')
    return evaluate(...args)
  }
  const error = await enqueueBatch(jobs('broken', 'ready'), opt).catch(e => e)
  expect(statuses(error)).toEqual(['unknown', 'accepted'])
  expect(send.mock.calls[0][0].Entries.map(row => row.Id)).toEqual(['1'])
})

test.each([
  ['blank code', { ...failed(), Code: ' ' }, { Id: '1', MessageId: 'm' }, ['unknown', 'accepted']],
  ['sentinel', failed('0'), { Id: '1', MessageId: 'duplicate' }, ['unknown', 'unknown']],
  ['conflict on failure', { ...failed(), MessageId: 'm' }, { Id: '1', MessageId: 'n' }, ['unknown', 'accepted']],
  ['conflict on success', failed('0'), { Id: '1', MessageId: 'm', SenderFault: false }, ['unknown', 'unknown']]
])('%s cannot release unconfirmed ownership', async (label, failure, positive, expected) => {
  send.mockResolvedValue({ Failed: [failure], Successful: [positive], $metadata: { attempts: 1 } })
  const error = await enqueueBatch(jobs('a', 'b'), opt).catch(e => e)
  expect(statuses(error)).toEqual(expected)
  expect(error.protocolFailure).toBe(true)
  expect(await redis.get(key('a'))).toMatch(/:pending:$/)
  expect(send).toHaveBeenCalledTimes(1)
})

test('single send cannot confirm the legacy duplicate sentinel', async () => {
  send.mockResolvedValue({ MessageId: 'duplicate' })
  const error = await enqueue('jobs', 'test', opt).catch(e => e)
  expect(statuses(error)).toEqual(['unknown'])
  expect(await redis.get(key('test'))).toMatch(/:pending:$/)
})

test('direct acceptance details remain accessible without serializing body-derived keys', async () => {
  send.mockResolvedValue({ ...refusal(), Successful: [{ Id: '1', MessageId: 'm' }] })
  const error = await enqueueBatch(jobs('private-first', 'private-second'), opt).catch(e => e)
  expect(statuses(error)).toEqual(['rejected', 'accepted'])
  expect(error.results[0].QdoneDeduplicationId).toContain('private-second')
  expect(error.outcomes[0].QdoneDeduplicationId).toContain('private-first')
  expect(JSON.stringify(error) + inspect(error) + error.stack).not.toContain('private-')
})

test.each([true, false])('an ambiguous prior attempt is never resubmitted, FIFO %s', async fifo => {
  send.mockRejectedValueOnce(new RequestThrottled({ $metadata: { attempts: 2, httpStatusCode: 400 } }))
  const error = await enqueueBatch(jobs('a'), { ...opt, fifo }).catch(e => e)
  expect(statuses(error)).toEqual(['unknown'])
  expect(send).toHaveBeenCalledTimes(1)
  expect(await redis.get(key('a'))).toMatch(/:pending:$/)
})

test.each([true, false])('a stale generation cannot send again, FIFO %s', async fifo => {
  opt.fifo = fifo
  send.mockRejectedValueOnce(new RequestThrottled({ $metadata: { attempts: 1, httpStatusCode: 400 } }))
  delay.mockImplementationOnce(async () => {
    await redis.del(key('a'))
    await enqueueBatch(jobs('a'), opt)
  })
  const error = await enqueueBatch(jobs('a'), opt).catch(e => e)
  expect(statuses(error)).toEqual(['rejected'])
  expect(send).toHaveBeenCalledTimes(2)
  const owner = send.mock.calls[1][0].Entries[0].MessageAttributes.QdoneDeduplicationOwner.StringValue
  expect(await redis.get(key('a'))).toContain(owner + ':0:accepted:m-0')
})

test('anonymous claims cannot establish retry ownership', async () => {
  delete opt.dedupProtocol
  send.mockRejectedValueOnce(new RequestThrottled({ $metadata: { attempts: 1, httpStatusCode: 400 } }))
  const error = await enqueueBatch(jobs('a'), opt).catch(e => e)
  expect(statuses(error)).toEqual(['rejected'])
  expect(send).toHaveBeenCalledTimes(1)
  expect(await redis.get(key('a'))).toBe('1')
})

test('independent legacy groups can finish without passing an unresolved FIFO predecessor', async () => {
  delete opt.dedupProtocol
  opt.fifo = true
  await redis.set(key('waiting'), 'owner-v1:' + 'a'.repeat(32) + ':0:pending:', 'EX', 300)
  const pairs = jobs('waiting', 'follower', 'independent')
  pairs[2].messageOptions = { groupId: 'other' }
  const error = await enqueueBatch(pairs, opt).catch(e => e)
  expect(statuses(error)).toEqual(['unknown', 'notAttempted', 'accepted'])
  expect(send.mock.calls[0][0].Entries.map(row => row.Id)).toEqual(['2'])
})

test.each(['persist', 'unavailable', 'confirmed'])('a %s key cannot authorize a new send', async mode => {
  send.mockRejectedValueOnce(new RequestThrottled({ $metadata: { attempts: 1, httpStatusCode: 400 } }))
  delay.mockImplementationOnce(async () => {
    if (mode === 'persist') await redis.persist(key('a'))
    if (mode === 'unavailable') redis.eval = async () => { throw new Error('offline') }
    if (mode === 'confirmed') {
      const pending = await redis.get(key('a'))
      await redis.set(key('a'), pending.replace(':pending:', ':accepted:other'), 'EX', 30)
    }
  })
  const error = await enqueueBatch(jobs('a'), opt).catch(e => e)
  expect(statuses(error)).toEqual(['rejected'])
  expect(send).toHaveBeenCalledTimes(1)
  if (mode === 'confirmed') expect(await redis.get(key('a'))).toMatch(/:accepted:other$/)
})

test('a previously stored legacy sentinel cannot certify acceptance', async () => {
  await redis.set(key('sentinel'), 'owner-v1:' + 'a'.repeat(32) + ':0:accepted:duplicate', 'EX', 30)
  const error = await enqueueBatch(jobs('sentinel'), opt).catch(e => e)
  expect(statuses(error)).toEqual(['unknown'])
  expect(send).not.toHaveBeenCalled()
})
