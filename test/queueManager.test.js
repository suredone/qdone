/* eslint-env jest */

import { ListQueuesCommand } from '@aws-sdk/client-sqs'
import { QueueManager } from '../src/scheduler/queueManager.js'
import { defaults, getOptionsWithDefaults } from '../src/defaults.js'
import { qrlCacheClear } from '../src/qrlCache.js'
import { setSQSClient } from '../src/sqs.js'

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

test.each([
  [{}, ['x', 'x.fifo']],
  [{ includeFailed: true }, ['x', 'x.fifo', 'x_failed', 'x_failed.fifo']],
  [{ fifo: true }, ['x.fifo']],
  [{ includeDead: true }, ['x', 'x.fifo', 'x_dead', 'x_dead.fifo']],
  [{ failSuffix: 'ailed' }, ['x', 'x.fifo']],
  [{ dlqSuffix: '_hold' }, ['x', 'x.fifo']],
  [{ failSuffix: 'fifo' }, ['x', 'x_failed']]
])('wildcard queue selection with %j', async (options, expected) => {
  const names = ['x', 'x.fifo', 'x_failed', 'x_failed.fifo', 'x_dead', 'x_dead.fifo']
  setSQSClient({
    async send (command) {
      expect(command).toBeInstanceOf(ListQueuesCommand)
      expect(command.input.QueueNamePrefix).toBe('qdone_x')
      return { QueueUrls: names.map(name => 'fixture:///qdone_' + name) }
    }
  })
  const qm = new QueueManager({ ...defaults, ...options }, ['x*'])
  try {
    await qm.resolvePromise
    expect(qm.getPairs().map(pair => pair.qname).sort()).toEqual(expected.map(name => 'qdone_' + name))
  } finally {
    setSQSClient()
    qrlCacheClear()
    await qm.shutdown()
  }
})
