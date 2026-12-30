/**
 * Implementation of checks and caching of checks to determine if queues are idle.
 */
import chalk from 'chalk'
import { getSQSClient } from './sqs.js'
import { getCloudWatchClient } from './cloudWatch.js'
import { getOptionsWithDefaults } from './defaults.js'
import { GetQueueAttributesCommand, DeleteQueueCommand, QueueDoesNotExist } from '@aws-sdk/client-sqs'
import { GetMetricStatisticsCommand } from '@aws-sdk/client-cloudwatch'
import { normalizeFailQueueName, normalizeDLQName, getQnameUrlPairs, fifoSuffix } from './qrlCache.js'
import { getCache, getCacheClient } from './cache.js'
// const AWS = require('aws-sdk')

import Debug from 'debug'
const debug = Debug('qdone:idleQueues')

// Queue attributes we check to determine idle
export const attributeNames = [
  'ApproximateNumberOfMessages',
  'ApproximateNumberOfMessagesNotVisible',
  'ApproximateNumberOfMessagesDelayed'
]

// CloudWatch metrics we check to determine idle
const metricNames = [
  'NumberOfMessagesSent',
  'NumberOfMessagesReceived',
  'NumberOfMessagesDeleted',
  'ApproximateNumberOfMessagesVisible',
  'ApproximateNumberOfMessagesNotVisible',
  'ApproximateNumberOfMessagesDelayed',
  //    'NumberOfEmptyReceives',
  'ApproximateAgeOfOldestMessage'
]

/**
 * Actual SQS call, used in conjunction with cache.
 */
export async function _cheapIdleCheck (qname, qrl, opt) {
  debug('_cheapIdleCheck', qname, qrl)
  try {
    const client = getSQSClient()
    const cmd = new GetQueueAttributesCommand({ AttributeNames: attributeNames, QueueUrl: qrl })
    const data = await client.send(cmd)
    debug('data', data)
    const result = data.Attributes
    result.queue = qname.slice(opt.prefix.length)
    // We are idle if all the messages attributes are zero
    const status = data.$metadata?.httpStatusCode
    result.idle = (status === undefined || status === 200) && attributeNames.every(k => result[k] === '0')
    result.exists = true
    debug({ result, SQS: 1 })
    return { result, SQS: 1 }
  } catch (e) {
    debug({ _cheapIdleCheck: e })
    if (e instanceof QueueDoesNotExist) {
      return { result: { idle: undefined, exists: false }, SQS: 1 }
    } else {
      throw e
    }
  }
}

// Keep idle discovery to one read. Only queues with pending timers need a
// second command to atomically share a due wake across workers.
const promoteWake = `
local now = tonumber(redis.call('TIME')[1])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now - 150)
if redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now) > 0 then
  redis.call('SETEX', KEYS[1], 30, '{"idle":false,"exists":true,"wakeId":"due-' .. now .. '"}')
end
if redis.call('ZCARD', KEYS[2]) == 0 then redis.call('DEL', KEYS[3]) end
return redis.call('GET', KEYS[1])
`

const promotions = new Map()

// A stalled optional promotion cannot hold up sibling queues or accumulate
// another request on every pass. A late promotion still publishes its wake.
async function promote (client, idle, schedule, marker, cached) {
  if (!promotions.has(idle)) {
    let timer
    const attempt = client.eval(promoteWake, 3, idle, schedule, marker)
      .catch(() => undefined)
      .finally(() => promotions.delete(idle))
    const timeout = new Promise(resolve => { timer = setTimeout(resolve, 100) })
    promotions.set(idle, Promise.race([attempt, timeout]).finally(() => clearTimeout(timer)))
  }
  const value = await promotions.get(idle)
  return value ?? cached
}

async function readActivity (key, qrl, opt) {
  const client = getCacheClient(opt)
  if (!opt.activeOnly || qrl.endsWith('.fifo') || !client.mget) return getCache(key, opt)
  const idle = opt.cachePrefix + key
  const schedule = '{' + idle + '}:due'
  const marker = schedule + ':pending'
  try {
    const [cached, pending] = await client.mget(idle, marker)
    const value = pending ? await promote(client, idle, schedule, marker, cached) : cached
    return value ? JSON.parse(value) : undefined
  } catch {
    // A missing timer or unavailable script must not suppress ordinary discovery.
    return getCache(key, opt)
  }
}

/**
 * Gets queue attributes from the SQS api and assesses whether queue is idle
 * at this immediate moment.
 */
export async function cheapIdleCheck (qname, qrl, opt, cacheOnly = false) {
  debug('cheapIdleCheck', qname, qrl)
  // Just call the API if we don't have a cache
  if (!opt.cacheUri) return _cheapIdleCheck(qname, qrl, opt)

  // Otherwise check cache
  const key = 'cheap-idle-check:' + qrl
  const cacheResult = await readActivity(key, qrl, opt).catch(error => {
    if (!cacheOnly) throw error
    return undefined
  })
  debug({ cacheResult })
  if (cacheResult) {
    debug({ action: 'return resolved' })
    return { result: cacheResult, SQS: 0 }
  } else {
    if (cacheOnly) return { result: { idle: true }, SQS: 0 }
    // Cache miss, make call
    debug({ action: 'do real check' })
    const { result, SQS } = await _cheapIdleCheck(qname, qrl, opt)
    debug({ action: 'setCache', key, result })
    // A send may have published a wake while SQS was reporting stale attributes.
    const ok = await getCacheClient(opt).set(opt.cachePrefix + key, JSON.stringify(result), 'EX', opt.cacheTtlSeconds, 'NX')
    debug({ action: 'return result of set cache', ok })
    return { result, SQS }
  }
}

/**
 * Gets a single metric from the CloudWatch api.
 */
export async function getMetric (qname, qrl, metricName, opt) {
  debug('getMetric', qname, qrl, metricName)
  const now = new Date()
  const params = {
    StartTime: new Date(now.getTime() - 1000 * 60 * opt.idleFor),
    EndTime: now,
    MetricName: metricName,
    Namespace: 'AWS/SQS',
    Period: 3600,
    Dimensions: [{ Name: 'QueueName', Value: qname }],
    Statistics: ['Sum']
    // Unit: ['']
  }
  const client = getCloudWatchClient()
  const cmd = new GetMetricStatisticsCommand(params)
  const data = await client.send(cmd)
  debug('getMetric data', data)
  return {
    [metricName]: data.Datapoints.map(d => d.Sum).reduce((a, b) => a + b, 0)
  }
}

/**
 * Checks if a single queue is idle. First queries the cheap ($0.40/1M) SQS API and
 * continues to the expensive ($10/1M) CloudWatch API, checking to make sure there
 * were no messages in the queue in the specified time period. Only if all relevant
 * metrics show no messages, is it ok to delete the queue.
 *
 * Realistically, the number of CloudWatch calls will depend on usage patterns, but
 * I see a ~70% reduction in calls by checking metrics in the given order.
 * We could randomize the order, but for my test use case, it's always cheaper
 * to check NumberOfMessagesSent first, and is the primary indicator of use.
 */
export async function checkIdle (qname, qrl, opt) {
  // Do the cheap check first to make sure there is no data in flight at the moment
  debug('checkIdle', qname, qrl)
  const { result: cheapResult, SQS } = await cheapIdleCheck(qname, qrl, opt)
  debug('cheapResult', cheapResult)

  // Short circuit further calls if cheap result is conclusive
  if (cheapResult.idle === false || cheapResult.exists === false) {
    return {
      queue: qname.slice(opt.prefix.length),
      cheap: { SQS, result: cheapResult },
      idle: cheapResult.idle,
      exists: cheapResult.exists,
      apiCalls: { SQS, CloudWatch: 0 }
    }
  }

  // If we get here, there's nothing in the queue at the moment,
  // so we have to check metrics one at a time
  const apiCalls = { SQS, CloudWatch: 0 }
  const results = []
  let idle = true
  for (const metricName of metricNames) {
    // Check metrics in order
    const result = await getMetric(qname, qrl, metricName, opt)
    results.push(result)
    debug('getMetric result', result)
    apiCalls.CloudWatch++

    // Recalculate idle
    idle = result[metricName] === 0
    if (!idle) break // and stop checking metrics if we find evidence of activity
  }

  // Calculate stats
  const stats = Object.assign(
    {
      queue: qname.slice(opt.prefix.length),
      cheap: cheapResult,
      apiCalls,
      idle,
      exists: true
    },
    ...results // merge in results from CloudWatch
  )
  debug('checkIdle stats', stats)
  return stats
}

/**
 * Just deletes a queue.
 */
export async function deleteQueue (qname, qrl, opt) {
  const cmd = new DeleteQueueCommand({ QueueUrl: qrl })
  const result = await getSQSClient().send(cmd)
  debug(result)
  if (opt.verbose) console.error(chalk.blue('Deleted ') + qname.slice(opt.prefix.length))
  return {
    deleted: true,
    apiCalls: { SQS: 1, CloudWatch: 0 }
  }
}

/**
 * Treat a queue and its failed and dead queues as a unit, including orphaned siblings.
 */
export async function processQueueSet (qname, qrl, opt, batch = { vetoed: 0, partial: 0 }) {
  const normalize = { ...opt, fifo: qname.endsWith('.fifo') }
  const urlOptions = { ...normalize, prefix: '' }
  const members = [
    { name: qname, url: qrl },
    { name: normalizeFailQueueName(qname, normalize), url: normalizeFailQueueName(qrl, urlOptions) },
    { name: normalizeDLQName(qname, normalize), url: normalizeDLQName(qrl, urlOptions) }
  ]
  const apiCalls = { SQS: 0, CloudWatch: 0 }
  // Removing the suffix must leave a real parent inside the requested prefix.
  const invalidParent = !qname || qname === fifoSuffix || !qname.startsWith(opt.prefix)
  const overlap = opt.failSuffix.endsWith(opt.dlqSuffix) || opt.dlqSuffix.endsWith(opt.failSuffix) ||
    stripSuffixes(qname, opt) !== qname || members.slice(1).some(m => batch.parents?.has(m.name))
  if (invalidParent || (opt.delete && overlap)) {
    if (opt.delete) batch.vetoed++
    return { queue: qname, idle: false, apiCalls }
  }
  for (const member of members) {
    const check = await checkIdle(member.name, member.url, opt)
    member.exists = check.exists
    member.idle = check.idle
    apiCalls.SQS += check.apiCalls.SQS
    apiCalls.CloudWatch += check.apiCalls.CloudWatch
    if (check.idle && opt.verbose) console.error(chalk.blue('Queue ') + member.name.slice(opt.prefix.length) + chalk.blue(' has been ') + 'idle' + chalk.blue(' for the last ') + opt.idleFor + chalk.blue(' minutes.'))
  }

  const existing = members.filter(m => m.exists !== false)
  const idle = existing.length > 0 && existing.every(m => m.exists && m.idle)
  const result = { queue: qname, idle, apiCalls }
  if (!opt.delete || !idle) return result

  // Cached absence can also be stale. Verify membership and counts without
  // the cache, leaving the main queue as close to its deletion as possible.
  for (const member of [members[1], members[2], members[0]]) {
    apiCalls.SQS++
    try {
      const { result: fresh } = await _cheapIdleCheck(member.name, member.url, opt)
      if (fresh.exists === member.exists && (!fresh.exists || fresh.idle)) continue
    } catch (error) {
      debug('idle recheck failed', error)
    }
    batch.vetoed++
    return { ...result, idle: false }
  }

  let deleted = 0
  try {
    for (const member of existing) {
      await deleteQueue(member.name, member.url, opt)
      apiCalls.SQS++
      deleted++
    }
  } catch (error) {
    if (deleted) batch.partial++
    throw error
  }
  return result
}

//
// Strips failed and dlq suffix from a queue name or URL
//
export function stripSuffixes (queueName, opt) {
  const extension = queueName.endsWith(fifoSuffix) ? fifoSuffix : ''
  const base = queueName.slice(0, queueName.length - extension.length)
  const suffix = [opt.dlqSuffix, opt.failSuffix].find(s => base.endsWith(s))
  return suffix ? base.slice(0, -suffix.length) + extension : queueName
}

//
// Resolve queues for listening loop listen
//
export async function idleQueues (queues, options) {
  const opt = getOptionsWithDefaults(options)
  if (opt.verbose) console.error(chalk.blue('Resolving queues: ') + queues.join(' '))
  const qnames = queues.map(queue => opt.prefix + queue)
  const entries = await getQnameUrlPairs(qnames, opt)
  debug('getQnameUrlPairs.then')
  if (opt.verbose) {
    console.error(chalk.blue('  done'))
    console.error()
  }

  // Filter out failed and dead queues, but if we have an orphaned fail or
  // dead queue, keep the original parent queue name so that orphans can be
  // deleted.
  const queueNames = new Set()
  const filteredEntries = entries.filter(entry => {
    const stripped = stripSuffixes(entry.qname, opt)
    if (queueNames.has(stripped)) return false
    queueNames.add(stripped)
    entry.qname = stripped
    entry.qrl = stripSuffixes(entry.qrl, opt)
    return true
  })

  // But only if we have queues to remove
  if (filteredEntries.length) {
    if (opt.verbose) {
      console.error(chalk.blue('Checking queues (in this order):'))
      console.error(filteredEntries.map(e =>
        '  ' + e.qname.slice(opt.prefix.length) + chalk.blue(' - ' + e.qrl)
      ).join('\n'))
      console.error()
    }
    // Finish independent sets before reporting totals, even when one delete failed.
    const batch = { parents: queueNames, vetoed: 0, partial: 0 }
    const pending = filteredEntries.map(e => processQueueSet(e.qname, e.qrl, opt, batch))
    if (!opt.delete) return Promise.all(pending)
    const sets = await Promise.allSettled(pending)
    if (opt.verbose || batch.vetoed || batch.partial) {
      console.error('Idle queue sets: ' + batch.vetoed + ' vetoed, ' + batch.partial + ' partial deletions.')
    }
    const failure = sets.find(set => set.status === 'rejected')
    if (failure) throw failure.reason
    return sets.map(set => set.value)
  }

  // Otherwise, let caller know
  return 'noQueues'
}

debug('loaded')
