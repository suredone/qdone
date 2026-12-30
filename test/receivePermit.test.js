import { jest } from '@jest/globals'
import { SQSClient } from '@aws-sdk/client-sqs'

const url = 'https://sqs.us-east-1.amazonaws.com/123456789012/work'
const job = { Body: 'true', MessageId: 'test', ReceiptHandle: 'latest' }

describe('serial receive custody', () => {
  let worker, setSQSClient
  beforeEach(async () => {
    jest.resetModules()
    worker = await import('../src/worker.js')
    ;({ setSQSClient } = await import('../src/sqs.js'))
  })

  it.each([
    [{ drainPendingReceives: true }, 1],
    [{ receivePermit: () => true }, 1],
    [{}, 0]
  ])('honors pending receives under %o and never polls the next queue', async (options, expected) => {
    const events = []
    setSQSClient({
      send: async command => {
        if (command.constructor.name === 'GetQueueUrlCommand') return { QueueUrl: url }
        events.push(command.constructor.name)
        if (command.constructor.name === 'DeleteMessageCommand') {
          expect(command.input.ReceiptHandle).toBe('latest')
          return {}
        }
        worker.requestShutdown()
        return { Messages: [job] }
      }
    })
    const stats = await worker.listen(['one', 'two'], options)
    expect(stats.jobsSucceeded).toBe(expected)
    expect(events).toEqual(['ReceiveMessageCommand', ...Array(expected).fill('DeleteMessageCommand')])
  })

  it('keeps a paused worker closed without looking up queues, then resumes', async () => {
    const send = jest.fn(async command => command.constructor.name === 'GetQueueUrlCommand' ? { QueueUrl: url } : {})
    setSQSClient({ send })
    for (const receivePermit of [() => false, () => 1, () => { throw new Error() }, async () => true, async () => { throw new Error() }]) {
      expect(await worker.listen(['work'], { receivePermit })).toMatchObject({ paused: true })
    }
    expect(send).not.toHaveBeenCalled()
    expect(await worker.listen(['work'], { receivePermit: () => true })).toMatchObject({ noJobs: 1 })
    expect(send).toHaveBeenCalledTimes(2)
  })

  it.each([true, false])('distinguishes a pause from an empty round during discovery or polling (activeOnly %p)', async activeOnly => {
    let open = true
    setSQSClient({
      send: async command => {
        if (command.constructor.name === 'GetQueueUrlCommand') return { QueueUrl: url }
        open = false
        return { Attributes: { ApproximateNumberOfMessages: '0', ApproximateNumberOfMessagesDelayed: '0', ApproximateNumberOfMessagesNotVisible: '0' } }
      }
    })
    const options = { receivePermit: () => open, activeOnly }
    expect(await worker.listen(['work'], options)).toMatchObject({ paused: true })
  })

  it('refuses a misconfigured gate', async () => {
    setSQSClient({ send: async () => ({ QueueUrl: url }) })
    await expect(worker.listen(['work'], { receivePermit: false })).rejects.toThrow(/receivePermit/)
  })

  it('rechecks before receiving from another queue in the same round', async () => {
    let open = true
    const receive = jest.fn()
    setSQSClient({
      send: async command => {
        if (command.constructor.name === 'GetQueueUrlCommand') return { QueueUrl: url }
        open = false
        receive()
        return {}
      }
    })
    await worker.listen(['one', 'two'], { receivePermit: () => open })
    expect(receive).toHaveBeenCalledTimes(1)
  })
})

describe.each(['worker', 'consumer'])('%s checks each actual SDK transport attempt', engine => {
  it.each(['signing', 'retry', 'shutdown'])('stops during %s', async phase => {
    jest.resetModules()
    const worker = await import('../src/worker.js')
    const consumer = await import('../src/consumer.js')
    let open = true
    const handle = jest.fn(async () => {
      open = false
      throw Object.assign(new Error('offline transient failure'), { name: 'TimeoutError' })
    })
    const client = new SQSClient({
      region: 'us-east-1',
      maxAttempts: 2,
      credentials: async () => {
        if (phase === 'signing') open = false
        if (phase === 'shutdown') {
          if (engine === 'worker') worker.requestShutdown()
          else await consumer.requestShutdown()
        }
        return { accessKeyId: 'fixture', secretAccessKey: 'fixture' }
      },
      requestHandler: { handle }
    })
    ;(await import('../src/sqs.js')).setSQSClient(client)
    const options = { receivePermit: () => open, waitTime: 1, drainPendingReceives: true }
    if (engine === 'worker') {
      expect(await worker.pollForJobs('work', url, options)).toMatchObject({ paused: true })
    } else {
      await expect(consumer.getMessages(url, options, 1)).rejects.toThrow(/intake/)
    }
    expect(handle).toHaveBeenCalledTimes(phase === 'retry' ? 1 : 0)
    client.destroy()
  })
})
