/* eslint-env jest */
import { jest } from '@jest/globals'
import { channel } from 'node:diagnostics_channel'
import Redis from 'ioredis-mock'
import { enqueue, enqueueBatch, sendMessageBatch } from '../src/enqueue.js'
import { getOptionsWithDefaults } from '../src/defaults.js'
import { qrlCacheClear, qrlCacheSet } from '../src/qrlCache.js'
import { setSQSClient } from '../src/sqs.js'

const url = 'mock://work'
const opt = { prefix: '', sendRetries: 1 }
const immediate = []
const delayed = []
const onAccepted = value => immediate.push(value)
const onDelayed = value => delayed.push(value)
const pair = (queue, delay) => ({ queue, command: 'private-job', messageOptions: { delay } })
const row = Id => ({ Id, MessageId: 'opaque' })
const tick = () => new Promise(resolve => setImmediate(resolve))
let send
beforeEach(() => {
  send = jest.fn()
  setSQSClient({ send })
  qrlCacheClear()
  qrlCacheSet('work', url)
  qrlCacheSet('other', 'mock://other')
  channel('qdone:accepted').subscribe(onAccepted)
  channel('qdone:delayed').subscribe(onDelayed)
  jest.spyOn(console, 'error').mockImplementation(() => {})
  jest.spyOn(console, 'log').mockImplementation(() => {})
})
afterEach(() => {
  jest.restoreAllMocks()
  channel('qdone:accepted').unsubscribe(onAccepted)
  channel('qdone:delayed').unsubscribe(onDelayed)
  immediate.length = delayed.length = 0
})

test('single sends notify only after acceptance and preserve result identity', async () => {
  const result = { MessageId: 'opaque' }
  send.mockResolvedValue(result)
  await expect(enqueue('work', 'private-job', opt)).resolves.toBe(result)
  await enqueue('work', 'private-job', { ...opt, delay: 900 })
  expect(immediate).toEqual([url])
  expect(delayed).toEqual([{ queueUrl: url, delays: [900] }])
  expect(send).toHaveBeenCalledTimes(2)
})

test('mixed batch sends one immediate and one delayed hint with numeric delays in input order', async () => {
  send.mockResolvedValue({ Successful: ['3', '0', '2', '1'].map(row) })
  const pairs = [0, '7', 3, 0].map(delay => pair('work', delay))
  const result = await enqueueBatch(pairs, opt)
  expect(result.numFlushed).toBe(4)
  expect(immediate).toEqual([url])
  expect(delayed).toEqual([{ queueUrl: url, delays: [7, 3] }])
  expect(send).toHaveBeenCalledTimes(1)
})

test('partial responses wake only the accepted subset even when enqueue rejects', async () => {
  send.mockResolvedValue({
    Successful: [row('1'), row('2'), row('3'), row('3'), row('4'), { Id: '5' }, { Id: '6', MessageId: 'duplicate' }],
    Failed: ['0', '2'].map(Id => ({ Id, SenderFault: true, Code: 'Rejected' }))
  })
  const pairs = [0, 5, 6, 7, 8, 0, 10, 11].map(delay => pair('work', delay))
  await expect(enqueueBatch(pairs, opt)).rejects.toThrow()
  expect(immediate).toEqual([])
  expect(delayed).toEqual([{ queueUrl: url, delays: [5, 8] }])
  expect(send).toHaveBeenCalledTimes(1)
})

test('unknown, synthetic, invalid and rejected single responses never wake an idle queue', async () => {
  for (const result of [{}, { MessageId: ' ' }, { MessageId: 'duplicate' }, { MessageId: 'id', Code: 'error' }]) {
    send.mockResolvedValueOnce(result)
    await enqueue('work', 'private-job', opt)
  }
  send.mockRejectedValueOnce(new Error('unknown transport'))
  await expect(enqueue('work', 'private-job', opt)).rejects.toThrow()
  expect(immediate).toEqual([])
  expect(delayed).toEqual([])
})

test('batch omissions and malformed acknowledgments never create a positive hint', async () => {
  const input = [{ Id: '0', MessageBody: 'private-job' }]
  for (const result of [
    { Successful: [row('unknown')] },
    { Successful: [{ ...row('0'), SenderFault: false }] },
    { Successful: [row('0')], Failed: {} },
    { Successful: [row('0'), row('0')] },
    { Successful: [null] },
    {}
  ]) {
    send.mockResolvedValueOnce(result)
    await sendMessageBatch(url, 'work', input, getOptionsWithDefaults(opt))
  }
  expect(immediate).toEqual([])
  expect(delayed).toEqual([])
})

test('local duplicates produce no additional notification', async () => {
  const options = { ...opt, externalDedup: true, Redis, cacheUri: 'redis://fixture', dedupPeriod: 60 }
  send.mockResolvedValue({ MessageId: 'original' })
  await enqueue('work', 'private-job', options)
  await enqueue('work', 'private-job', options)
  await enqueueBatch([pair('work', 3)], options)
  expect(send).toHaveBeenCalledTimes(1)
  expect(immediate).toEqual([url])
  expect(delayed).toEqual([])
})

test.each(['lookup', 'flush'])('opt-in %s failure waits for a started sibling and preserves original rejection', async stage => {
  if (stage === 'lookup') qrlCacheClear()
  let finish
  const pending = new Promise(resolve => { finish = resolve })
  const original = new Error('first failure')
  send.mockRejectedValueOnce(original).mockReturnValueOnce(pending)
  let failure
  const operation = enqueueBatch([pair('work'), pair('other')], { ...opt, waitForSiblings: true })
    .catch(err => { failure = err })
  await tick()
  expect(send).toHaveBeenCalledTimes(2)
  expect(failure).toBeUndefined()
  finish(stage === 'lookup' ? { QueueUrl: 'mock://other' } : { Successful: [row('1')] })
  await operation
  expect(failure).toBe(original)
  expect(immediate).toEqual(stage === 'lookup' ? [] : ['mock://other'])
})

test('unconfigured callers retain fail-fast behavior', async () => {
  let finish
  const pending = new Promise(resolve => { finish = resolve })
  send.mockRejectedValueOnce(new Error('first failure')).mockReturnValueOnce(pending)
  await expect(enqueueBatch([pair('work'), pair('other')], opt)).rejects.toThrow('first failure')
  expect(immediate).toEqual([])
  finish({ Successful: [row('1')] })
  await tick()
  expect(immediate).toEqual(['mock://other'])
})

test('unreadable or conflicting broker metadata cannot turn observation into a retry', async () => {
  const result = { get MessageId () { throw new Error('bad metadata') } }
  send.mockResolvedValueOnce(result).mockResolvedValueOnce({ MessageId: 'id', $metadata: { httpStatusCode: 500 } })
  const response = await enqueue('work', 'private-job', opt)
  expect(response).toBe(result)
  await enqueue('work', 'private-job', opt)
  expect(send).toHaveBeenCalledTimes(2)
  expect(immediate).toEqual([])
})

test('ambiguous request IDs or invalid delays cannot be attributed to an accepted job', async () => {
  const entries = ['0', '0', '1', '2', '3'].map((Id, i) => ({
    Id,
    MessageBody: 'private-job',
    DelaySeconds: [0, 5, 901, -1, 2.5][i]
  }))
  send.mockResolvedValue({ Successful: ['0', '1', '2', '3'].map(row) })
  await sendMessageBatch(url, 'work', entries, getOptionsWithDefaults(opt))
  expect(immediate).toEqual([])
  expect(delayed).toEqual([])
})
