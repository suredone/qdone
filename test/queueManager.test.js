/* eslint-env jest */

import { ListQueuesCommand } from '@aws-sdk/client-sqs'
import { mockClient } from 'aws-sdk-client-mock'

import { QueueManager } from '../src/scheduler/queueManager.js'
import { getOptionsWithDefaults } from '../src/defaults.js'
import { getSQSClient, setSQSClient } from '../src/sqs.js'
import { qrlCacheClear } from '../src/qrlCache.js'

const qrl = 'https://sqs/sdqd_test'

// Build the manager without its constructor: that starts queue resolution against SQS, and
// updateIcehouse only needs the options and the icehouse table.
function manager (options) {
  const qm = Object.create(QueueManager.prototype)
  qm.opt = getOptionsWithDefaults(options)
  qm.icehouse = {}
  return qm
}

describe('QueueManager.updateIcehouse', () => {
  test('an empty receive waits at least the minimum backoff without a cap', () => {
    const qm = manager({})
    qm.updateIcehouse(qrl, true)
    expect(qm.icehouse[qrl].secondsToWait).toBeGreaterThanOrEqual(10)
    // The first empty receive seeds the entry at one and then counts itself
    expect(qm.icehouse[qrl].numEmptyReceives).toBe(2)
  })
  test('emptyReceiveBackoffSeconds caps the wait after a successful empty receive', () => {
    const qm = manager({ emptyReceiveBackoffSeconds: 5 })
    for (let i = 0; i < 4; i++) qm.updateIcehouse(qrl, true)
    expect(qm.icehouse[qrl].secondsToWait).toBeLessThanOrEqual(5)
    expect(qm.icehouse[qrl].numEmptyReceives).toBe(5)
  })
  test('a receive error keeps the escalating backoff even with the cap set', () => {
    const qm = manager({ emptyReceiveBackoffSeconds: 5 })
    for (let i = 0; i < 4; i++) qm.updateIcehouse(qrl, true, true)
    expect(qm.icehouse[qrl].secondsToWait).toBeGreaterThanOrEqual(10)
  })
  test('a non-empty receive releases the queue from the icehouse', () => {
    const qm = manager({ emptyReceiveBackoffSeconds: 5 })
    qm.updateIcehouse(qrl, true)
    qm.updateIcehouse(qrl, false)
    expect(qm.icehouse[qrl]).toBeUndefined()
  })
})

describe('QueueManager.resolveQueues suffix filtering', () => {
  let sqsMock

  beforeEach(() => {
    qrlCacheClear()
    setSQSClient()
    sqsMock = mockClient(getSQSClient())
  })

  afterEach(() => {
    sqsMock.restore()
    setSQSClient()
    qrlCacheClear()
  })

  test('excludes x_failed.fifo and x_dead.fifo for wildcard without --fifo or --include-failed', async () => {
    sqsMock.on(ListQueuesCommand).resolves({
      QueueUrls: [
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x',
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x.fifo',
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x_failed',
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x_failed.fifo',
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x_dead',
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x_dead.fifo'
      ]
    })

    const qm = new QueueManager(
      getOptionsWithDefaults({ fifo: false, includeFailed: false, includeDead: false }),
      ['x*']
    )
    try {
      await qm.resolvePromise
      const names = qm.selectedPairs.map(({ qname }) => qname).sort()
      expect(names).toEqual(['qdone_x', 'qdone_x.fifo'])
    } finally {
      await qm.shutdown()
    }
  })

  test('includes x_failed.fifo when --include-failed is set without --fifo', async () => {
    sqsMock.on(ListQueuesCommand).resolves({
      QueueUrls: [
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x',
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x_failed.fifo',
        'https://sqs.us-east-1.amazonaws.com/123456789012/qdone_x_dead.fifo'
      ]
    })

    const qm = new QueueManager(
      getOptionsWithDefaults({ fifo: false, includeFailed: true, includeDead: false }),
      ['x*']
    )
    try {
      await qm.resolvePromise
      const names = qm.selectedPairs.map(({ qname }) => qname).sort()
      expect(names).toEqual(['qdone_x', 'qdone_x_failed.fifo'])
    } finally {
      await qm.shutdown()
    }
  })
})
