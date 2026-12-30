import { jest } from '@jest/globals'
import { inspect } from 'node:util'
import { RequestThrottled } from '@aws-sdk/client-sqs'
import Redis from 'ioredis-mock'
import { enqueue, enqueueBatch, EnqueueAcceptanceError } from '../index.js'
import { formatMessage, sendMessageBatch } from '../src/enqueue.js'
import { getOptionsWithDefaults } from '../src/defaults.js'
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

test.each([202, 503])('HTTP %i cannot confirm a batch or single message', async httpStatusCode => {
  const $metadata = { attempts: 1, httpStatusCode }
  send.mockResolvedValueOnce({ Successful: [{ Id: '0', MessageId: 'positive' }], $metadata })
  const error = await enqueueBatch(jobs('first'), opt).catch(e => e)
  expect(statuses(error)).toEqual(['unknown'])
  expect(error.protocolFailure).toBe(true)
  expect(await redis.get(key('first'))).toMatch(/:pending:$/)
  send.mockResolvedValueOnce({ MessageId: 'positive', $metadata })
  expect(statuses(await enqueue('jobs', 'second', opt).catch(e => e))).toEqual(['unknown'])
  expect(await redis.get(key('second'))).toMatch(/:pending:$/)
  expect(send).toHaveBeenCalledTimes(2)
  expect(delay).not.toHaveBeenCalled()
})

test.each([{ Code: 'failure' }, { SenderFault: false }])('a contradictory single success remains unknown (%j)', async extra => {
  send.mockResolvedValueOnce({ MessageId: 'positive', ...extra })
  expect(statuses(await enqueue('jobs', 'single', opt).catch(e => e))).toEqual(['unknown'])
  expect(await redis.get(key('single'))).toMatch(/:pending:$/)
  expect(send).toHaveBeenCalledTimes(1)
})

test.each(['legacy', 'owner-v1'])('direct batch callers cannot bypass %s claims', async dedupProtocol => {
  const options = getOptionsWithDefaults({ ...opt, dedupProtocol })
  const submit = () => sendMessageBatch('mock://jobs', 'jobs', [formatMessage('a', '0', options)], options)
  await expect(submit()).resolves.toMatchObject({ Successful: [{ MessageId: 'm-0' }], Failed: [] })
  await expect(submit()).resolves.toMatchObject({
    Successful: [dedupProtocol === 'legacy'
      ? { MessageId: 'duplicate', Deduplicated: 'legacy' }
      : { MessageId: 'm-0', Deduplicated: 'confirmed' }]
  })
  expect(send).toHaveBeenCalledTimes(1)
})

test('a repeated direct input id must fail before reserving or sending', async () => {
  const options = getOptionsWithDefaults(opt)
  const entries = ['a', 'b'].map(body => formatMessage(body, '0', options))
  await expect(sendMessageBatch('mock://jobs', 'jobs', entries, options)).rejects.toThrow('Invalid batch entry ID')
  expect(send).not.toHaveBeenCalled()
  expect(await redis.get(key('a'))).toBeNull()
})

test.each([true, false])('direct native batches settle SenderFault=%s without replaying a success', async SenderFault => {
  const options = getOptionsWithDefaults({ sendRetries: 2 })
  const entries = ['a', 'b'].map((body, index) => formatMessage(body, index, options))
  send.mockResolvedValueOnce({
    Successful: [{ Id: '0', MessageId: 'accepted' }],
    Failed: [{ Id: '1', SenderFault, Code: 'InternalError' }],
    $metadata: { attempts: 1 }
  })
  const operation = sendMessageBatch('mock://jobs', 'jobs', entries, options)
  if (SenderFault) {
    expect(statuses(await operation.catch(e => e))).toEqual(['accepted', 'rejected'])
  } else {
    await expect(operation).resolves.toMatchObject({
      Successful: [{ Id: '0', MessageId: 'accepted' }, { Id: '1', MessageId: 'm-1' }], Failed: []
    })
  }
  const ids = send.mock.calls.map(([input]) => input.Entries.map(entry => entry.Id))
  expect(ids).toEqual(SenderFault ? [['0', '1']] : [['0', '1'], ['1']])
})

test.each([true, false])('reusing a prepared entry isolates stale results (accepted=%s)', async positive => {
  const options = getOptionsWithDefaults(opt)
  const entry = formatMessage('a', '0', options)
  const submit = () => sendMessageBatch('mock://jobs', 'jobs', [entry], options)
  const releases = []
  const hold = () => new Promise(resolve => {
    const started = resolve
    send.mockImplementationOnce(() => new Promise(resolve => {
      releases.push(resolve)
      started()
    }))
  })
  const firstStarted = hold()
  const secondStarted = hold()
  const first = submit().catch(error => error)
  await firstStarted
  await redis.del(key('a'))
  const second = submit()
  await secondStarted
  const current = await redis.get(key('a'))
  releases[0](positive ? { Successful: [{ Id: '0', MessageId: 'old' }] } : refusal())
  await first
  const afterOld = await redis.get(key('a'))
  releases[1]({ Successful: [{ Id: '0', MessageId: 'new' }] })
  await second
  expect(afterOld).toBe(current)
  expect(await redis.get(key('a'))).toMatch(/:accepted:new$/)
  expect(entry.MessageAttributes.QdoneDeduplicationOwner).toBeUndefined()
})

test('a direct caller cannot supply an owner token or omit the external dedup key', async () => {
  const options = getOptionsWithDefaults(opt)
  const entry = formatMessage('a', '0', options)
  const submit = () => sendMessageBatch('mock://jobs', 'jobs', [entry], options)
  entry.MessageAttributes.QdoneDeduplicationOwner = { DataType: 'String', StringValue: 'a'.repeat(32) }
  await expect(submit()).rejects.toThrow('Reserved deduplication owner')
  delete entry.MessageAttributes
  await expect(submit()).rejects.toThrow('Missing deduplication ID')
  expect(send).not.toHaveBeenCalled()
})

test('implicit legacy direct claims leave FIFO followers untouched and finish independent groups', async () => {
  const options = getOptionsWithDefaults({ ...opt, fifo: true })
  delete options.dedupProtocol
  const entries = ['waiting', 'follower', 'independent'].map((command, index) =>
    formatMessage(command, index, options, { groupId: index === 2 ? 'other' : 'first' }))
  await redis.set(key('waiting'), 'owner-v1:' + 'a'.repeat(32) + ':0:pending:', 'EX', 300)
  const error = await sendMessageBatch('mock://jobs', 'jobs', entries, options).catch(e => e)
  expect(statuses(error)).toEqual(['unknown', 'notAttempted', 'accepted'])
  expect(send.mock.calls[0][0].Entries.map(row => row.Id)).toEqual(['2'])
  expect(await redis.get(key('follower'))).toBeNull()
})
