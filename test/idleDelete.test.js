import { jest } from '@jest/globals'
import { ListQueuesCommand, GetQueueAttributesCommand, QueueDoesNotExist, DeleteQueueCommand } from '@aws-sdk/client-sqs'
import { GetMetricStatisticsCommand } from '@aws-sdk/client-cloudwatch'
import Redis from 'ioredis-mock'
import { getCacheClient, resetCache } from '../src/cache.js'
import { setCloudWatchClient } from '../src/cloudWatch.js'
import { setSQSClient } from '../src/sqs.js'
import { qrlCacheClear, qrlCacheSet } from '../src/qrlCache.js'
import { idleQueues as cli } from '../src/cli.js'
import { idleQueues, attributeNames } from '../src/idleQueues.js'

const base = 'https://sqs.example.com/123/'
const attributes = Object.fromEntries(attributeNames.map(name => [name, '0']))
const options = { prefix: 'app_', delete: true, verbose: false }
let stderr, stdout

beforeEach(() => {
  stderr = jest.spyOn(console, 'error').mockImplementation(() => {})
  stdout = jest.spyOn(console, 'log').mockImplementation(() => {})
})

afterEach(async () => {
  jest.restoreAllMocks()
  qrlCacheClear()
  await resetCache()
})

function transport ({ listed = ['jobs'], onRead = () => attributes, onDelete = () => {}, status = () => 200 } = {}) {
  const reads = []
  const deletes = []
  const metrics = []
  setCloudWatchClient({
    async send (command) {
      expect(command).toBeInstanceOf(GetMetricStatisticsCommand)
      metrics.push(command.input.Dimensions[0].Value)
      return { Datapoints: [{ Sum: 0 }] }
    }
  })
  setSQSClient({
    async send (command) {
      if (command instanceof ListQueuesCommand) {
        return { QueueUrls: listed.map(name => base + 'app_' + name) }
      }
      const { QueueUrl } = command.input
      const name = QueueUrl.slice(QueueUrl.lastIndexOf('/') + 1)
      if (command instanceof GetQueueAttributesCommand) {
        reads.push(QueueUrl)
        const data = await onRead(name, reads.filter(u => u === QueueUrl).length)
        if (data === null) throw new QueueDoesNotExist({})
        return { Attributes: data && { ...data }, $metadata: { httpStatusCode: status(reads.length) } }
      }
      expect(command).toBeInstanceOf(DeleteQueueCommand)
      deletes.push(QueueUrl)
      await onDelete(name)
      return {}
    }
  })
  return { reads, deletes, metrics }
}

test.each(['', '.fifo'])('rechecks siblings and then main before the first delete (%s)', async suffix => {
  const expected = ['', '_failed', '_dead'].map(s => base + 'app_jobs' + s + suffix)
  const { reads, deletes, metrics } = transport({
    listed: ['jobs_failed' + suffix, 'jobs' + suffix, 'jobs_dead' + suffix],
    onDelete: () => expect(reads).toEqual([...expected, expected[1], expected[2], expected[0]])
  })
  const result = await idleQueues(['jobs*', '*'], options)
  expect(deletes).toEqual(expected)
  expect(metrics).toHaveLength(21)
  expect(result).toEqual([{ queue: 'app_jobs' + suffix, idle: true, apiCalls: { SQS: 9, CloudWatch: 21 } }])
})

test.each([
  ['app_jobs', { ...attributes, [attributeNames[0]]: '1' }],
  ['app_jobs_failed', { ...attributes, [attributeNames[1]]: '1' }],
  ['app_jobs_dead', { ...attributes, [attributeNames[2]]: '1' }],
  ['app_jobs', { [attributeNames[0]]: '0' }],
  ['app_jobs', undefined],
  ['app_jobs_dead', null],
  ['app_jobs_failed', new Error('throttled')]
])('vetoes a changed or unreadable %s on the last check (%p)', async (target, final) => {
  const { deletes } = transport({
    onRead (name, n) {
      if (name !== target || n === 1) return attributes
      if (final instanceof Error) throw final
      return final
    }
  })
  const result = await cli(['jobs*', '--delete', '--prefix', 'app_', '--idle-for', '1440'])
  expect(result[0].idle).toBe(false)
  expect(deletes).toEqual([])
  expect(stdout).not.toHaveBeenCalled()
  expect(stderr).toHaveBeenCalledWith(expect.stringContaining('1 veto'))
})

test('a cached idle or missing member never authorizes deletion', async () => {
  const opt = { ...options, Redis, cacheUri: 'redis://localhost', cachePrefix: 'cache:' }
  const cache = getCacheClient(opt)
  for (const suffix of ['', '_failed', '_dead']) {
    const cached = suffix === '_dead' ? { exists: false } : { idle: true, exists: true }
    await cache.set('cache:cheap-idle-check:' + base + 'app_jobs' + suffix, JSON.stringify(cached))
  }
  const { reads, metrics, deletes } = transport()
  const [result] = await idleQueues(['jobs*'], opt)
  expect(reads).toEqual([base + 'app_jobs_failed', base + 'app_jobs_dead'])
  expect(metrics).toHaveLength(14)
  expect(deletes).toEqual([])
  expect(result.idle).toBe(false)
})

test('dry runs report idle orphans, exclude missing sets and respect a busy dead queue', async () => {
  const { reads, deletes } = transport({
    listed: ['jobs_failed', 'gone', 'busy', 'orphan_dead.fifo'],
    onRead (name) {
      if (name === 'app_busy_dead') return { ...attributes, [attributeNames[0]]: '1' }
      return ['app_busy', 'app_jobs_failed', 'app_orphan_dead.fifo'].includes(name) ? attributes : null
    }
  })
  await cli(['*', '--prefix', 'app_'])
  expect(reads).toHaveLength(12)
  expect(deletes).toEqual([])
  expect(stdout.mock.calls).toEqual([['app_jobs'], ['app_orphan.fifo']])
})

test('a remaining orphan can be removed on the next cleanup pass', async () => {
  const { deletes } = transport({
    listed: ['jobs_dead.fifo'],
    onRead: name => name.endsWith('_dead.fifo') ? attributes : null
  })
  await cli(['jobs*', '--prefix', 'app_', '--delete'])
  expect(deletes).toEqual([base + 'app_jobs_dead.fifo'])
  expect(stdout.mock.calls).toEqual([['app_jobs.fifo']])
})

test('a partial delete aborts that set, preserves failure and counts sibling vetoes', async () => {
  const error = new Error('unconfirmed delete')
  const { deletes } = transport({
    listed: ['jobs', 'busy'],
    onRead: (name, n) => name === 'app_busy' && n === 2 ? null : attributes,
    onDelete (name) {
      if (name === 'app_jobs_failed') throw error
    }
  })
  await expect(cli(['*', '--prefix', 'app_', '--delete'])).rejects.toBe(error)
  expect(deletes).toEqual([base + 'app_jobs', base + 'app_jobs_failed'])
  expect(stderr).toHaveBeenCalledWith(expect.stringContaining('1 vetoed, 1 partial'))
  expect(stdout).not.toHaveBeenCalled()
})

test('a cached idle snapshot cannot hide new work on the main queue', async () => {
  const opt = { ...options, Redis, cacheUri: 'redis://localhost', cachePrefix: 'cache:' }
  const cache = getCacheClient(opt)
  const urls = ['', '_failed', '_dead'].map(s => base + 'app_jobs' + s)
  for (const url of urls) {
    await cache.set('cache:cheap-idle-check:' + url, JSON.stringify({ idle: true, exists: true }))
  }
  const { reads, metrics, deletes } = transport({
    onRead: name => name === 'app_jobs' ? { ...attributes, [attributeNames[1]]: '1' } : attributes
  })
  const [result] = await idleQueues(['jobs*'], opt)
  expect(result).toEqual({ queue: 'app_jobs', idle: false, apiCalls: { SQS: 3, CloudWatch: 21 } })
  expect(metrics).toHaveLength(21)
  expect(reads).toEqual([urls[1], urls[2], urls[0]])
  expect(deletes).toEqual([])
})

test('an initial delete error rejects without claiming partial success', async () => {
  const failure = new Error('could not delete')
  const { deletes } = transport({
    onDelete () { throw failure }
  })
  await expect(idleQueues(['jobs*'], options)).rejects.toBe(failure)
  expect(deletes).toEqual([base + 'app_jobs'])
  expect(stderr).not.toHaveBeenCalled()
})

test('only a literal FIFO extension can follow the sibling suffix', async () => {
  const { deletes } = transport({ listed: ['jobs_failedXfifo'] })
  await idleQueues(['jobs*'], options)
  expect(deletes).toEqual(['', '_failed', '_dead'].map(s => base + 'app_jobs_failedXfifo' + s))
})

test('overlapping sets and colliding suffixes cannot target the same queue twice', async () => {
  const { deletes } = transport({ listed: ['jobs', 'jobs_failed_failed', 'other'] })
  await idleQueues(['*'], options)
  expect(deletes).toEqual(['', '_failed', '_dead'].map(s => base + 'app_other' + s))
  expect(stderr).toHaveBeenCalledWith(expect.stringContaining('2 vetoed'))
  const invalid = transport()
  await idleQueues(['*'], { ...options, failSuffix: '_dead' })
  expect(invalid.deletes).toEqual([])
  expect(stderr).toHaveBeenCalledWith(expect.stringContaining('1 vetoed'))
})

test('explicit non-success response metadata vetoes a zero-count recheck', async () => {
  const { deletes } = transport({ status: n => n === 6 ? 503 : 200 })
  const [result] = await idleQueues(['*'], options)
  expect(result.idle).toBe(false)
  expect(deletes).toEqual([])
  expect(stderr).toHaveBeenCalledWith(expect.stringContaining('1 vetoed'))
})

test.each([
  ['app_', 'app_failed'],
  ['app_', 'app_dead.fifo'],
  ['', '_failed'],
  ['', '_dead.fifo']
])('a suffix cannot remove the prefix or the whole name (%s, %s)', async (prefix, name) => {
  const { reads, metrics, deletes } = transport()
  qrlCacheSet(name, base + name)
  for (const remove of [true, false]) {
    const [result] = await idleQueues([name.slice(prefix.length)], { prefix, delete: remove })
    expect(result.idle).toBe(false)
  }
  expect(reads).toEqual([])
  expect(metrics).toEqual([])
  expect(deletes).toEqual([])
  expect(stderr).toHaveBeenCalledWith(expect.stringContaining('1 vetoed'))
})
