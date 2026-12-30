import os from 'os'
import { jest } from '@jest/globals'
import Redis from 'ioredis-mock'
import { getCacheClient, resetCache } from '../src/cache.js'
import { getOptionsWithDefaults } from '../src/defaults.js'
import { cheapIdleCheck } from '../src/idleQueues.js'
import { QueueManager } from '../src/scheduler/queueManager.js'
import { setSQSClient } from '../src/sqs.js'
import { listen } from '../src/worker.js'

describe('shared activity during cached idle discovery', () => {
  const opt = getOptionsWithDefaults({
    prefix: 'test_',
    cachePrefix: 'fixture:',
    activeOnly: true,
    cacheTtlSeconds: 120,
    cacheUri: 'redis://fixture.invalid',
    Redis
  })
  const url = 'https://fixture.invalid/test_jobs'
  const key = opt.cachePrefix + 'cheap-idle-check:' + url
  const due = '{' + key + '}:due'
  const marker = due + ':pending'
  const empty = { Attributes: { ApproximateNumberOfMessages: '0', ApproximateNumberOfMessagesNotVisible: '0', ApproximateNumberOfMessagesDelayed: '0' } }
  let redis, manager, attributes, receives

  beforeEach(async () => {
    jest.useFakeTimers()
    jest.spyOn(Math, 'random').mockReturnValue(0.5)
    redis = getCacheClient(opt)
    await redis.flushall()
    attributes = jest.fn(async () => empty)
    receives = 0
    setSQSClient({
      send: async command => {
        switch (command.constructor.name) {
          case 'GetQueueUrlCommand': return { QueueUrl: 'https://fixture.invalid/' + command.input.QueueName }
          case 'GetQueueAttributesCommand': return attributes()
          case 'ReceiveMessageCommand': receives++; return {}
          default: throw new Error(command.constructor.name)
        }
      }
    })
    manager = new QueueManager(opt, ['jobs'])
    await manager.resolvePromise
  })

  afterEach(async () => {
    await manager.shutdown()
    await resetCache()
    jest.restoreAllMocks()
    jest.useRealTimers()
  })

  async function schedule (...seconds) {
    const now = Math.floor(Date.now() / 1000)
    for (const delta of seconds) await redis.zadd(due, now + delta, now + delta)
    await redis.setex(marker, 1051, '1')
  }

  async function immediate (id) {
    await redis.setex(key, 30, JSON.stringify({ idle: false, exists: true, wakeId: id }))
  }

  it('does not issue extra idle polls or scripts for unmarked queues', async () => {
    const script = jest.spyOn(redis, 'eval')
    await jest.advanceTimersByTimeAsync(90000)
    expect(await listen(['jobs'], opt)).toBe('noQueues')
    expect(script).not.toHaveBeenCalled()
    expect(attributes).toHaveBeenCalledTimes(1)
    expect(receives).toBe(0)
  })

  it('wakes once per distinct hint during successful-empty backoff', async () => {
    manager.updateIcehouse(url, true)
    await immediate('one')
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(1)
    manager.updateIcehouse(url, true)
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(0)
    await immediate('two')
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(1)
    expect(attributes).toHaveBeenCalledTimes(1)
  })

  it('does not reactivate ordinary cached work between discovery passes', async () => {
    await redis.setex(key, 90, JSON.stringify({ idle: false, exists: true }))
    manager.updateIcehouse(url, true)
    await jest.advanceTimersByTimeAsync(21000)
    expect(manager.getPairs()).toHaveLength(0)
    await jest.advanceTimersByTimeAsync(9000)
    expect(manager.getPairs()).toHaveLength(1)
  })

  it('does not reuse a wake after an intermittent hint miss', async () => {
    await redis.setex(key, 45, JSON.stringify({ idle: false, exists: true, wakeId: 'single' }))
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(1)
    manager.updateIcehouse(url, true)
    jest.spyOn(redis, 'mget').mockRejectedValueOnce(new Error('read'))
    jest.spyOn(redis, 'get').mockRejectedValueOnce(new Error('fallback'))
    await jest.advanceTimersByTimeAsync(20000)
    expect(manager.getPairs()).toHaveLength(0)
    expect(attributes).toHaveBeenCalledTimes(1)
  })

  it('retains normal TTL fallback if the marker or timer is lost', async () => {
    await redis.setex(marker, 1051, '1')
    attributes.mockResolvedValue({ Attributes: { ...empty.Attributes, ApproximateNumberOfMessages: '1' } })
    await jest.advanceTimersByTimeAsync(110000)
    expect(manager.getPairs()).toHaveLength(0)
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(1)
    expect(attributes).toHaveBeenCalledTimes(2)
  })

  it('shares elapsed timers with the serial worker without losing later deadlines', async () => {
    await schedule(15, 15, 60)
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(0)
    expect(await listen(['jobs'], opt)).toBe('noQueues')
    expect(receives).toBe(0)
    await jest.advanceTimersByTimeAsync(6000)
    await listen(['jobs'], opt)
    expect(receives).toBe(1)
    expect(await redis.zcard(due)).toBe(1)
    await jest.advanceTimersByTimeAsync(4000)
    expect(manager.getPairs()).toHaveLength(1)
    manager.updateIcehouse(url, true)
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(0)
    await jest.advanceTimersByTimeAsync(30000)
    expect(manager.getPairs()).toHaveLength(1)
    expect(await redis.get(marker)).toBeNull()
    expect(await redis.zcard(due)).toBe(0)
  })

  it('does not bypass receive-error cooldown or promote a FIFO queue timer', async () => {
    manager.updateIcehouse(url, true, true)
    manager.updateIcehouse(url, true, true)
    await schedule(2)
    const script = jest.spyOn(redis, 'eval')
    await jest.advanceTimersByTimeAsync(80000)
    expect(manager.getPairs()).toHaveLength(0)
    await cheapIdleCheck('test_jobs.fifo', url + '.fifo', opt)
    expect(script).not.toHaveBeenCalled()
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(1)
  })

  it('does not let a slow optional promotion stall another queue or pile up requests', async () => {
    manager.queues.push('ready')
    await redis.setex(key.replace('jobs', 'ready'), 30, JSON.stringify({ idle: false, exists: true }))
    await schedule(2)
    let release
    const stalled = new Promise(resolve => { release = resolve })
    const script = jest.spyOn(redis, 'eval').mockReturnValueOnce(stalled)
    try {
      await jest.advanceTimersByTimeAsync(20500)
      expect(manager.getPairs().map(pair => pair.qname)).toEqual(['test_ready'])
      expect(script).toHaveBeenCalledTimes(1)
    } finally { release(null) }
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs().map(pair => pair.qname)).toContain('test_jobs')
  })

  it.each(['failure', 'expiry'])('preserves an observed immediate wake through script %s', async mode => {
    await schedule(60)
    await immediate('one')
    jest.spyOn(redis, 'eval').mockImplementationOnce(async () => {
      if (mode === 'failure') throw new Error('unsupported')
      await redis.del(key)
      return null
    })
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(1)
    expect(attributes).toHaveBeenCalledTimes(1)
  })

  it('does not let an older overlapping refresh overwrite a newer wake', async () => {
    await redis.del(key)
    let release
    const pending = new Promise(resolve => { release = resolve })
    attributes.mockReturnValueOnce(pending)
    await jest.advanceTimersByTimeAsync(10000)
    const first = manager.resolvePromise
    await immediate('new')
    await jest.advanceTimersByTimeAsync(10000)
    expect(manager.getPairs()).toHaveLength(1)
    release(empty)
    await first
    expect(manager.getPairs()).toHaveLength(1)
    expect(JSON.parse(await redis.get(key)).wakeId).toBe('new')
  })
})

describe('an older outstanding poll cannot cancel a newer hint', () => {
  it.each([false, true])('preserves error backoff only for failed polls (error %p)', async error => {
    jest.resetModules()
    jest.useFakeTimers()
    jest.spyOn(Math, 'random').mockReturnValue(0.5)
    jest.spyOn(os, 'freemem').mockReturnValue(1000)
    jest.spyOn(os, 'totalmem').mockReturnValue(1000)
    const { SystemMonitor } = await import('../src/scheduler/systemMonitor.js')
    jest.spyOn(SystemMonitor.prototype, 'measure').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'reportLatency').mockImplementation(() => {})
    jest.spyOn(SystemMonitor.prototype, 'getLoad').mockReturnValue(0)
    const opts = getOptionsWithDefaults({
      prefix: 'test_',
      cacheUri: 'redis://fixture.invalid',
      cachePrefix: 'race:',
      Redis,
      activeOnly: true,
      disableLog: true
    })
    const url = 'https://fixture.invalid/test_jobs'
    const cache = (await import('../src/cache.js')).getCacheClient(opts)
    const wake = id => cache.setex('race:cheap-idle-check:' + url, 30, JSON.stringify({ idle: false, exists: true, wakeId: id }))
    let release
    const waiting = new Promise(resolve => { release = resolve })
    let polls = 0
    ;(await import('../src/sqs.js')).setSQSClient({
      send: async command => {
        if (command.constructor.name === 'GetQueueUrlCommand') return { QueueUrl: url }
        if (command.constructor.name !== 'ReceiveMessageCommand') throw new Error('Unexpected request')
        if (++polls === 1) {
          await waiting
          if (error) throw new Error('offline receive failure')
        }
        return {}
      }
    })
    const consumer = await import('../src/consumer.js')
    await wake('first')
    const running = consumer.processMessages(['jobs'], async () => {}, opts)
    try {
      await jest.advanceTimersByTimeAsync(500)
      expect(polls).toBe(1)
      await wake('next')
      await jest.advanceTimersByTimeAsync(10000)
      expect(polls).toBe(1)
      release()
      await jest.advanceTimersByTimeAsync(1000)
      expect(polls).toBe(error ? 1 : 2)
    } finally {
      release()
      const stopping = consumer.requestShutdown()
      await jest.advanceTimersByTimeAsync(2000)
      await Promise.all([running, stopping])
      jest.restoreAllMocks()
      jest.useRealTimers()
    }
  })
})
