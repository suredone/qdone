import { jest } from '@jest/globals'
import {
  CreateQueueCommand,
  GetQueueUrlCommand,
  GetQueueAttributesCommand,
  SendMessageCommand,
  SendMessageBatchCommand,
  QueueDoesNotExist,
  QueueDeletedRecently,
  RequestThrottled
} from '@aws-sdk/client-sqs'
import { mockClient } from 'aws-sdk-client-mock'
import 'aws-sdk-client-mock-jest'

import {
  getOrCreateFailQueue,
  getOrCreateQueue,
  getOrCreateDLQ,
  getQueueAttributes,
  formatMessage,
  sendMessage,
  sendMessageBatch,
  addMessage,
  flushMessages,
  enqueue,
  enqueueBatch,
  EnqueueAcceptanceError
} from '../src/enqueue.js'
import { getSQSClient, setSQSClient } from '../src/sqs.js'
import { qrlCacheSet, qrlCacheClear } from '../src/qrlCache.js'
import { getOptionsWithDefaults } from '../src/defaults.js'
import { resetCache } from '../src/cache.js'
import { loadBatchFiles } from '../src/cli.js'

getSQSClient()
const client = getSQSClient()
jest.useFakeTimers()

// Always clear qrl cache at the beginning of each test
beforeEach(qrlCacheClear)

describe('getOrCreateQueue', () => {
  test('cached qrl returns without calling api', async () => {
    const opt = getOptionsWithDefaults({ prefix: '' })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const fqname = qname + opt.failSuffix
    const fqrl = qrl + opt.failSuffix
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    qrlCacheSet(qname, qrl)
    qrlCacheSet(fqname, fqrl)
    await expect(
      getOrCreateQueue(qname, opt)
    ).resolves.toBe(qrl)
    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueAttributesCommand, 0)
    expect(sqsMock).toHaveReceivedCommandTimes(CreateQueueCommand, 0)
  })

  test('if queue exists, only makes GetQueueUrl api call', async () => {
    const opt = getOptionsWithDefaults({ prefix: '' })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolvesOnce({ QueueUrl: qrl })
      // .on(GetQueueUrlCommand, { QueueName: qname + opt.failSuffix })
      // .resolvesOnce({ QueueUrl: qrl + opt.failSuffix })
    await expect(
      getOrCreateQueue(qname, opt)
    ).resolves.toBe(qrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    // expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: qname + opt.failSuffix })
  })

  test('fifo variant of above works too', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', fifo: true, verbose: true })
    const qname = 'testqueue.fifo'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolvesOnce({ QueueUrl: qrl })
      // .on(GetQueueUrlCommand, { QueueName: qname + opt.failSuffix })
      // .resolvesOnce({ QueueUrl: qrl + opt.failSuffix })
    await expect(
      getOrCreateQueue(qname, opt)
    ).resolves.toBe(qrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    // expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: qname + opt.failSuffix })
  })

  test('unexpected errors are re-thrown', async () => {
    const opt = getOptionsWithDefaults({ prefix: '' })
    const qname = 'testqueue'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .rejectsOnce(new Error('something unexpected'))
    await expect(
      getOrCreateQueue(qname, opt)
    ).rejects.toThrow('something unexpected')
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
  })

  test('if queue dne and fqueue exists, check fail queue arn and create queue', async () => {
    const opt = getOptionsWithDefaults({ prefix: '' })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .rejectsOnce(new QueueDoesNotExist())
      .on(GetQueueUrlCommand, { QueueName: qname + opt.failSuffix })
      .resolvesOnce({ QueueUrl: qrl + opt.failSuffix })
      .on(GetQueueAttributesCommand, { QueueUrl: qrl + opt.failSuffix })
      .resolvesOnce({ Attributes: { QueueArn: 'foobar' } })
      .on(CreateQueueCommand, { QueueName: qname })
      .resolvesOnce({ QueueUrl: qrl })
    await expect(
      getOrCreateQueue(qname, opt)
    ).resolves.toBe(qrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: qname + opt.failSuffix })
    expect(sqsMock).toHaveReceivedNthCommandWith(3, GetQueueAttributesCommand, { QueueUrl: qrl + opt.failSuffix })
    expect(sqsMock).toHaveReceivedNthCommandWith(4, CreateQueueCommand, {
      QueueName: qname,
      Attributes: {
        MessageRetentionPeriod: '1209600',
        RedrivePolicy: '{"deadLetterTargetArn":"foobar","maxReceiveCount":1}'
      }
    })
  })

  test('fifo variant of above', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true, fifo: true, verbose: true })
    const basename = 'testqueue'
    const qname = basename + '.fifo'
    const baseurl = `https://sqs.us-east-1.amazonaws.com/foobar/${basename}`
    const qrl = baseurl + '.fifo'
    const fqname = basename + opt.failSuffix + '.fifo'
    const fqrl = baseurl + opt.failSuffix + '.fifo'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .rejectsOnce(new QueueDoesNotExist())
      .on(GetQueueUrlCommand, { QueueName: fqname })
      .resolvesOnce({ QueueUrl: fqrl })
      .on(GetQueueAttributesCommand, { QueueUrl: fqrl })
      .resolvesOnce({ Attributes: { QueueArn: 'foobar' } })
      .on(CreateQueueCommand, { QueueName: qname })
      .resolvesOnce({ QueueUrl: qrl })
    await expect(
      getOrCreateQueue(basename, opt)
    ).resolves.toBe(qrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: fqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(3, GetQueueAttributesCommand, { QueueUrl: fqrl })
    expect(sqsMock).toHaveReceivedNthCommandWith(4, CreateQueueCommand, {
      QueueName: qname,
      Attributes: {
        FifoQueue: 'true',
        MessageRetentionPeriod: '1209600',
        RedrivePolicy: '{"deadLetterTargetArn":"foobar","maxReceiveCount":1}'
      }
    })
  })

  test('tag variant of above', async () => {
    const tags = { Role: 'app', Environment: 'production' }
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true, fifo: true, verbose: true, tags })
    const basename = 'testqueue'
    const qname = basename + '.fifo'
    const baseurl = `https://sqs.us-east-1.amazonaws.com/foobar/${basename}`
    const qrl = baseurl + '.fifo'
    const fqname = basename + opt.failSuffix + '.fifo'
    const fqrl = baseurl + opt.failSuffix + '.fifo'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .rejectsOnce(new QueueDoesNotExist())
      .on(GetQueueUrlCommand, { QueueName: fqname })
      .resolvesOnce({ QueueUrl: fqrl })
      .on(GetQueueAttributesCommand, { QueueUrl: fqrl })
      .resolvesOnce({ Attributes: { QueueArn: 'foobar' } })
      .on(CreateQueueCommand, { QueueName: qname })
      .resolvesOnce({ QueueUrl: qrl })
    await expect(
      getOrCreateQueue(basename, opt)
    ).resolves.toBe(qrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: fqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(3, GetQueueAttributesCommand, { QueueUrl: fqrl })
    expect(sqsMock).toHaveReceivedNthCommandWith(4, CreateQueueCommand, {
      QueueName: qname,
      Attributes: {
        FifoQueue: 'true',
        MessageRetentionPeriod: '1209600',
        RedrivePolicy: '{"deadLetterTargetArn":"foobar","maxReceiveCount":1}'
      },
      tags
    })
  })
})

describe('getOrCreateFailQueue', () => {
  test('cached qrl returns without calling api', async () => {
    const opt = getOptionsWithDefaults({ prefix: '' })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const fqname = qname + opt.failSuffix
    const fqrl = qrl + opt.failSuffix
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    qrlCacheSet(fqname, fqrl)
    await expect(
      getOrCreateFailQueue(qname, opt)
    ).resolves.toBe(fqrl)
    await expect(
      getOrCreateFailQueue(fqname, opt)
    ).resolves.toBe(fqrl)
    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueAttributesCommand, 0)
    expect(sqsMock).toHaveReceivedCommandTimes(CreateQueueCommand, 0)
  })

  test('if fqueue dne and dlq exists, get dlq arn and create fqueue', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const fqname = qname + opt.failSuffix
    const fqrl = qrl + opt.failSuffix
    const dqname = qname + opt.dlqSuffix
    const dqrl = qrl + opt.dlqSuffix
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: fqname })
      .rejectsOnce(new QueueDoesNotExist())
      .on(GetQueueUrlCommand, { QueueName: dqname })
      .resolvesOnce({ QueueUrl: dqrl })
      .on(GetQueueAttributesCommand, { QueueUrl: dqrl })
      .resolvesOnce({ Attributes: { QueueArn: 'foobar' } })
      .on(CreateQueueCommand, { QueueName: fqname })
      .resolvesOnce({ QueueUrl: fqrl })
    await expect(
      getOrCreateFailQueue(qname, opt)
    ).resolves.toBe(fqrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: fqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: dqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(3, GetQueueAttributesCommand, { QueueUrl: dqrl })
    expect(sqsMock).toHaveReceivedNthCommandWith(4, CreateQueueCommand, {
      QueueName: fqname,
      Attributes: {
        DelaySeconds: '120',
        MessageRetentionPeriod: '1209600',
        RedrivePolicy: '{"deadLetterTargetArn":"foobar","maxReceiveCount":3}'
      }
    })
  })

  test('unexpected errors are re-thrown', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const fqname = qname + opt.failSuffix
    const fqrl = qrl + opt.failSuffix
    const dqname = qname + opt.dlqSuffix
    const dqrl = qrl + opt.dlqSuffix
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: fqname })
      .rejectsOnce(new Error('something unexpected'))
      .on(GetQueueUrlCommand, { QueueName: dqname })
      .resolvesOnce({ QueueUrl: dqrl })
      .on(GetQueueAttributesCommand, { QueueUrl: dqrl })
      .resolvesOnce({ Attributes: { QueueArn: 'foobar' } })
      .on(CreateQueueCommand, { QueueName: fqname })
      .resolvesOnce({ QueueUrl: fqrl })
    await expect(
      getOrCreateFailQueue(qname, opt)
    ).rejects.toThrow('something unexpected')
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: fqname })
  })

  test('fifo version of above', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true, fifo: true, verbose: true })
    const basename = 'testqueue'
    const qname = 'testqueue.fifo'
    const baseurl = `https://sqs.us-east-1.amazonaws.com/foobar/${basename}`
    const fqname = basename + opt.failSuffix + '.fifo'
    const fqrl = baseurl + opt.failSuffix + '.fifo'
    const dqname = basename + opt.dlqSuffix + '.fifo'
    const dqrl = baseurl + opt.dlqSuffix + '.fifo'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: fqname })
      .rejectsOnce(new QueueDoesNotExist())
      .on(GetQueueUrlCommand, { QueueName: dqname })
      .resolvesOnce({ QueueUrl: dqrl })
      .on(GetQueueAttributesCommand, { QueueUrl: dqrl })
      .resolvesOnce({ Attributes: { QueueArn: 'foobar' } })
      .on(CreateQueueCommand, { QueueName: fqname })
      .resolvesOnce({ QueueUrl: fqrl })
    await expect(
      getOrCreateFailQueue(qname, opt)
    ).resolves.toBe(fqrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: fqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: dqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(3, GetQueueAttributesCommand, { QueueUrl: dqrl })
    expect(sqsMock).toHaveReceivedNthCommandWith(4, CreateQueueCommand, {
      QueueName: fqname,
      Attributes: {
        DelaySeconds: '120',
        FifoQueue: 'true',
        MessageRetentionPeriod: '1209600',
        RedrivePolicy: '{"deadLetterTargetArn":"foobar","maxReceiveCount":3}'
      }
    })
  })
})

describe('getOrCreateDLQ', () => {
  test('cached qrl returns without calling api', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const dqname = qname + opt.dlqSuffix
    const dqrl = qrl + opt.dlqSuffix
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    qrlCacheSet(dqname, dqrl)
    await expect(
      getOrCreateDLQ(qname, opt)
    ).resolves.toBe(dqrl)
    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueAttributesCommand, 0)
    expect(sqsMock).toHaveReceivedCommandTimes(CreateQueueCommand, 0)
  })

  test('if dlq dne, create it', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const dqname = qname + opt.dlqSuffix
    const dqrl = qrl + opt.dlqSuffix
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: dqname })
      .rejectsOnce(new QueueDoesNotExist())
      .on(CreateQueueCommand, { QueueName: dqname })
      .resolvesOnce({ QueueUrl: dqrl })
    await expect(
      getOrCreateDLQ(qname, opt)
    ).resolves.toBe(dqrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: dqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, CreateQueueCommand, {
      QueueName: dqname,
      Attributes: { MessageRetentionPeriod: '1209600' }
    })
  })

  test('fifo version of above', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true, fifo: true, verbose: true })
    const basename = 'testqueue'
    const qname = 'testqueue.fifo'
    const baseurl = `https://sqs.us-east-1.amazonaws.com/foobar/${basename}`
    const dqname = basename + opt.dlqSuffix + '.fifo'
    const dqrl = baseurl + opt.dlqSuffix + '.fifo'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: dqname })
      .rejectsOnce(new QueueDoesNotExist())
      .on(CreateQueueCommand, { QueueName: dqname })
      .resolvesOnce({ QueueUrl: dqrl })
    await expect(
      getOrCreateDLQ(qname, opt)
    ).resolves.toBe(dqrl)
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: dqname })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, CreateQueueCommand, {
      QueueName: dqname,
      Attributes: { FifoQueue: 'true', MessageRetentionPeriod: '1209600' }
    })
  })

  test('unexpected errors are re-thrown', async () => {
    const opt = getOptionsWithDefaults({ prefix: '', dlq: true })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const dqname = qname + opt.dlqSuffix
    const dqrl = qrl + opt.dlqSuffix
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: dqname })
      .rejectsOnce(new Error('something unexpected'))
      .on(CreateQueueCommand, { QueueName: dqname })
      .resolvesOnce({ QueueUrl: dqrl })
    await expect(
      getOrCreateDLQ(qname, opt)
    ).rejects.toThrow('something unexpected')
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: dqname })
  })
})

describe('getQueueAttributes', () => {
  test('all attributes get queried', async () => {
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueAttributesCommand, { QueueUrl: qrl })
      .resolves({
        Attributes: {
          QueueArn: `arn:aws:sqs:us-east-1:foob ar:${qname}`,
          ApproximateNumberOfMessages: '0',
          ApproximateNumberOfMessagesNotVisible: '0',
          ApproximateNumberOfMessagesDelayed: '0',
          CreatedTimestamp: '1701880336',
          LastModifiedTimestamp: '1701880336',
          VisibilityTimeout: '30',
          MaximumMessageSize: '262144',
          MessageRetentionPeriod: '345600',
          DelaySeconds: '0',
          ReceiveMessageWaitTimeSeconds: '0',
          SqsManagedSseEnabled: 'true'
        }
      })
    expect(
      getQueueAttributes(qrl)
    ).resolves.toEqual({
      Attributes: {
        QueueArn: `arn:aws:sqs:us-east-1:foob ar:${qname}`,
        ApproximateNumberOfMessages: '0',
        ApproximateNumberOfMessagesNotVisible: '0',
        ApproximateNumberOfMessagesDelayed: '0',
        CreatedTimestamp: '1701880336',
        LastModifiedTimestamp: '1701880336',
        VisibilityTimeout: '30',
        MaximumMessageSize: '262144',
        MessageRetentionPeriod: '345600',
        DelaySeconds: '0',
        ReceiveMessageWaitTimeSeconds: '0',
        SqsManagedSseEnabled: 'true'
      }
    })
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(1, GetQueueAttributesCommand, {
        QueueUrl: qrl,
        AttributeNames: ['All']
      })
  })
})

describe('formatMessage', () => {
  test('basic format is followed', async () => {
    const opt = getOptionsWithDefaults()
    const cmd = 'sd BulkStatusModel finalizeAll'
    expect(formatMessage(cmd, undefined, opt)).toEqual({ MessageBody: cmd })
  })
  test('message with a specific id gets formatted', async () => {
    const opt = getOptionsWithDefaults()
    const cmd = 'sd BulkStatusModel finalizeAll'
    const id = '1234'
    expect(formatMessage(cmd, id, opt)).toEqual({ MessageBody: cmd, Id: id })
  })
  test('per-message delay sets DelaySeconds', async () => {
    const opt = getOptionsWithDefaults()
    const cmd = 'sd BulkStatusModel finalizeAll'
    expect(formatMessage(cmd, '0', opt, { delay: 30 })).toEqual({ MessageBody: cmd, Id: '0', DelaySeconds: 30 })
  })
  test('per-message delay overrides global delay', async () => {
    const opt = getOptionsWithDefaults({ delay: 10 })
    const cmd = 'sd BulkStatusModel finalizeAll'
    expect(formatMessage(cmd, '0', opt, { delay: 30 })).toEqual({ MessageBody: cmd, Id: '0', DelaySeconds: 30 })
  })
})

describe('sendMessage', () => {
  test('basic send works', async () => {
    const options = {}
    const opt = getOptionsWithDefaults()
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageCommand, { QueueUrl: qrl })
      .resolves({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    await expect(
      sendMessage(qrl, qname, cmd, options)
    ).resolves.toEqual({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageCommand,
        Object.assign({ QueueUrl: qrl }, formatMessage(cmd, null, opt))
      )
  })

  test('fifo send works', async () => {
    const groupId = 'foo'
    const deduplicationId = 'bar'
    const options = { fifo: true, 'group-id': groupId, 'deduplication-id': deduplicationId }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageCommand, { QueueUrl: qrl })
      .resolves({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    await expect(
      sendMessage(qrl, qname, cmd, opt)
    ).resolves.toEqual({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    expect(sqsMock).toHaveReceivedNthCommandWith(
      1, SendMessageCommand,
      Object.assign({}, formatMessage(cmd, null, opt), { QueueUrl: qrl, MessageGroupId: opt.groupId })
    )
  })

  test('delay option works', async () => {
    const groupId = 'foo'
    const deduplicationId = 'bar'
    const options = {
      delay: 15,
      fifo: true,
      'group-id': groupId,
      'deduplication-id': deduplicationId
    }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageCommand, { QueueUrl: qrl })
      .resolves({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    await expect(
      sendMessage(qrl, qname, cmd, opt)
    ).resolves.toEqual({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(
        1,
        SendMessageCommand,
        Object.assign({
          QueueUrl: qrl,
          MessageGroupId: groupId,
          DelaySeconds: options.delay
        }, formatMessage(cmd, null, opt))
      )
  })

  test('retryable exceptions cause retry', async () => {
    const groupId = 'foo'
    const deduplicationId = 'bar'
    const options = {
      delay: 15,
      fifo: true,
      'group-id': groupId,
      'deduplication-id': deduplicationId
    }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageCommand, { QueueUrl: qrl })
      .rejectsOnce(new RequestThrottled({ $metadata: { attempts: 1, httpStatusCode: 400 } }))
      // .rejectsOnce(new KmsThrottled())
      // .rejectsOnce(new QueueDoesNotExist())
      .resolvesOnce({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    const promise = sendMessage(qrl, qname, cmd, opt)

    await Promise.resolve() // shouldRetry()
    await Promise.resolve() // await this.delay(attemptNumber)
    jest.runAllTimers() // delay() -> setTimeout()

    await Promise.resolve() // await action
    await Promise.resolve() // await action
    jest.runAllTimers() // not sure why here

    await expect(promise).resolves.toEqual({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(
        2,
        SendMessageCommand,
        formatMessage(cmd, null, opt, { groupId, delay: options.delay, deduplicationId })
      )
  })

  test('QueueDoesNotExist error handling calls cache invalidation', async () => {
    const options = { prefix: '', sendRetries: 1 } // Set retries to 1 to avoid infinite loops
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)

    // Set up cache to avoid initial queue creation
    qrlCacheSet(qname, qrl)

    // Mock SendMessage to fail with QueueDoesNotExist every time
    sqsMock
      .on(SendMessageCommand, { QueueUrl: qrl })
      .rejects(new QueueDoesNotExist())
      // Mock GetQueueUrl to return the URL when getOrCreateQueue is called
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })

    // This should trigger the QueueDoesNotExist error handling but ultimately fail
    await expect(
      sendMessage(qrl, qname, cmd, opt)
    ).rejects.toThrow(QueueDoesNotExist)

    // Verify SendMessage was called (triggering the error handling)
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageCommand, 1)
    // Verify GetQueueUrl was called during queue recreation - this confirms the error handling code was executed
    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueUrlCommand, 1)
  })
})

describe('sendMessageBatch', () => {
  test('basic batch works', async () => {
    const opt = getOptionsWithDefaults()
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    const messages = [
      formatMessage(cmd, 0, opt),
      formatMessage(cmd, 1, opt)
    ]
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolves({ Successful: messages.map(({ Id }) => ({ MD5OfMessageBody: md5, MessageId: messageId, Id })) })
    await expect(
      sendMessageBatch(qrl, qname, messages, opt)
    ).resolves.toEqual({ Successful: messages.map(({ Id }) => ({ MD5OfMessageBody: md5, MessageId: messageId, Id })) })
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageBatchCommand,
        Object.assign({ QueueUrl: qrl, Entries: messages })
      )
  })

  test('batch with delay works', async () => {
    const options = { delay: 15 }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    const messages = [
      formatMessage(cmd, 0, opt),
      formatMessage(cmd, 1, opt)
    ]
    messages[0].DelaySeconds = options.delay
    messages[1].DelaySeconds = options.delay
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolves({ Successful: messages.map(({ Id }) => ({ MD5OfMessageBody: md5, MessageId: messageId, Id })) })
    await expect(
      sendMessageBatch(qrl, qname, messages, options)
    ).resolves.toEqual({ Successful: messages.map(({ Id }) => ({ MD5OfMessageBody: md5, MessageId: messageId, Id })) })
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageBatchCommand,
        Object.assign({ QueueUrl: qrl, Entries: messages })
      )
  })

  test('fifo batch works', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const groupId = 'buzz'
    const options = {
      prefix: '',
      fifo: true,
      'group-id': groupId,
      uuidFunction: () => messageId
    }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const md5 = 'foobar'
    const messages = [
      Object.assign({ MessageDeduplicationId: messageId, MessageGroupId: groupId }, formatMessage(cmd, 0, opt)),
      Object.assign({ MessageDeduplicationId: messageId, MessageGroupId: groupId }, formatMessage(cmd, 1, opt))
    ]
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolves({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0', MessageGroupId: groupId },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1', MessageGroupId: groupId }
        ]
      })
    await expect(
      sendMessageBatch(qrl, qname, messages, options)
    ).resolves.toEqual({
      Successful: [
        { MD5OfMessageBody: md5, MessageId: messageId, Id: '0', MessageGroupId: groupId },
        { MD5OfMessageBody: md5, MessageId: messageId, Id: '1', MessageGroupId: groupId }
      ]
    })
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageBatchCommand,
        Object.assign({ QueueUrl: qrl, Entries: messages })
      )
  })

  test('fifo batch with group-id-per-message works', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const groupId = 'buzz'
    const options = {
      prefix: '',
      'group-id-per-message': true,
      uuidFunction: () => messageId
    }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const md5 = 'foobar'
    const messages = [
      Object.assign({ MessageDeduplicationId: messageId, MessageGroupId: groupId }, formatMessage(cmd, 0, opt)),
      Object.assign({ MessageDeduplicationId: messageId, MessageGroupId: groupId }, formatMessage(cmd, 1, opt))
    ]
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolves({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0', MessageGroupId: groupId },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1', MessageGroupId: groupId }
        ]
      })
    await expect(
      sendMessageBatch(qrl, qname, messages, options)
    ).resolves.toEqual({
      Successful: [
        { MD5OfMessageBody: md5, MessageId: messageId, Id: '0', MessageGroupId: groupId },
        { MD5OfMessageBody: md5, MessageId: messageId, Id: '1', MessageGroupId: groupId }
      ]
    })
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageBatchCommand,
        Object.assign({ QueueUrl: qrl, Entries: messages })
      )
  })

  test('QueueDoesNotExist error handling calls cache invalidation and queue recreation', async () => {
    const options = { prefix: '', sendRetries: 1 }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)

    // Set up cache
    qrlCacheSet(qname, qrl)

    const messages = [formatMessage(cmd, 0, opt)]

    // SendMessageBatch always fails with QueueDoesNotExist
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .rejects(new QueueDoesNotExist())
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })

    await expect(
      sendMessageBatch(qrl, qname, messages, opt)
    ).rejects.toMatchObject({ name: 'EnqueueAcceptanceError', failure: { phase: 'sqs-send', code: 'QueueDoesNotExist' } })

    // Verify cache invalidation triggered queue recreation
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 1)
    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueUrlCommand, 1)
  })
})

describe('addMessage / flushMessages', () => {
  test('basic add/flush cycle works', async () => {
    const options = {}
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueueFlushMessages'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    const sendBuffer = {}

    // First 9 should not flush
    expect(addMessage(qrl, qname, cmd, 0, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 1, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 2, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 3, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 4, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 5, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 6, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 7, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 8, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })

    // Now we should see a flush
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '2' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '3' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '4' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '5' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '6' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '7' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '8' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '9' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '10' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '11' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '12' }
        ]
      })

    // And the next one should flush all 10
    expect(addMessage(qrl, qname, cmd, 9, options, sendBuffer)).resolves.toEqual({
      numFlushed: 10,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' },
        { MessageId: messageId, Id: '2' },
        { MessageId: messageId, Id: '3' },
        { MessageId: messageId, Id: '4' },
        { MessageId: messageId, Id: '5' },
        { MessageId: messageId, Id: '6' },
        { MessageId: messageId, Id: '7' },
        { MessageId: messageId, Id: '8' },
        { MessageId: messageId, Id: '9' }
      ]
    })

    // And add three more
    expect(addMessage(qrl, qname, cmd, 10, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 11, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 12, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    // should flush those three
    await expect(flushMessages(qrl, qname, options, sendBuffer)).resolves.toEqual({
      numFlushed: 3,
      results: [
        { MessageId: messageId, Id: '10' },
        { MessageId: messageId, Id: '11' },
        { MessageId: messageId, Id: '12' }
      ]
    })
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageBatchCommand,
        Object.assign({
          QueueUrl: qrl,
          Entries: [
            formatMessage(cmd, 0, opt),
            formatMessage(cmd, 1, opt),
            formatMessage(cmd, 2, opt),
            formatMessage(cmd, 3, opt),
            formatMessage(cmd, 4, opt),
            formatMessage(cmd, 5, opt),
            formatMessage(cmd, 6, opt),
            formatMessage(cmd, 7, opt),
            formatMessage(cmd, 8, opt),
            formatMessage(cmd, 9, opt)
          ]
        })
      )
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        2,
        SendMessageBatchCommand,
        Object.assign({
          QueueUrl: qrl,
          Entries: [
            formatMessage(cmd, 10, opt),
            formatMessage(cmd, 11, opt),
            formatMessage(cmd, 12, opt)
          ]
        })
      )
  })

  test('dedup id is returned when activated', async () => {
    const options = {
      // externalDedup: true,
      cacheUri: 'redis://localhost',
      cachePrefix: 'qdone:enqueue:',
      cacheTtlSeconds: 1
    }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueueDedupIdReturn'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    const message = {
      MessageBody: 'sd BulkStatusModel finalizeAll',
      Id: '0',
      MessageAttributes: {
        QdoneDeduplicationId: {
          StringValue: 'sha1:{ed646457f61480d6b4b8441d1e192fa1be44e561}:body:sd_BulkStatusModel_finalizeAll',
          DataType: 'String'
        }
      }
    }
    const sendBuffer = {
      [qrl]: [message]
    }

    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' }
        ]
      })

    await expect(flushMessages(qrl, qname, opt, sendBuffer)).resolves.toEqual({
      numFlushed: 1,
      results: [
        {
          Id: '0',
          MessageId: messageId,
          QdoneDeduplicationId: 'sha1:{ed646457f61480d6b4b8441d1e192fa1be44e561}:body:sd_BulkStatusModel_finalizeAll'
        }
      ]
    })

    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageBatchCommand,
        Object.assign({
          QueueUrl: qrl,
          Entries: [message]
        })
      )
  })

  test('failed messages fail the whole batch', async () => {
    const options = { dlq: false }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    const sendBuffer = {}

    // First 9 should not flush
    expect(addMessage(qrl, qname, cmd, 0, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 1, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 2, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 3, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 4, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 5, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 6, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 7, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 8, options, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })

    // Now we should see a flush
    setSQSClient(sqsMock)
    sqsMock
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '2' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '3' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '4' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '5' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '6' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '7' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '8' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '9' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '10' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '11' }
        ],
        Failed: [
          { SenderFault: true, Id: '25', Code: 'XYZ', Message: 'You messed up.' }
        ]
      })

    // And the next one should flush all 10
    expect(addMessage(qrl, qname, cmd, 9, opt, sendBuffer)).resolves.toEqual({
      numFlushed: 10,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' },
        { MessageId: messageId, Id: '2' },
        { MessageId: messageId, Id: '3' },
        { MessageId: messageId, Id: '4' },
        { MessageId: messageId, Id: '5' },
        { MessageId: messageId, Id: '6' },
        { MessageId: messageId, Id: '7' },
        { MessageId: messageId, Id: '8' },
        { MessageId: messageId, Id: '9' }
      ]
    })

    // And add three more
    expect(addMessage(qrl, qname, cmd, 10, opt, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 11, opt, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    expect(addMessage(qrl, qname, cmd, 12, opt, sendBuffer)).resolves.toEqual({ numFlushed: 0, results: [] })
    // should flush those three
    await expect(flushMessages(qrl, qname, opt, sendBuffer))
      .rejects.toThrow('One or more message failures')
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        1,
        SendMessageBatchCommand,
        Object.assign({
          QueueUrl: qrl,
          Entries: [
            formatMessage(cmd, 0, opt),
            formatMessage(cmd, 1, opt),
            formatMessage(cmd, 2, opt),
            formatMessage(cmd, 3, opt),
            formatMessage(cmd, 4, opt),
            formatMessage(cmd, 5, opt),
            formatMessage(cmd, 6, opt),
            formatMessage(cmd, 7, opt),
            formatMessage(cmd, 8, opt),
            formatMessage(cmd, 9, opt)
          ]
        })
      )
    expect(sqsMock)
      .toHaveReceivedNthSpecificCommandWith(
        2,
        SendMessageBatchCommand,
        Object.assign({
          QueueUrl: qrl,
          Entries: [
            formatMessage(cmd, 10, opt),
            formatMessage(cmd, 11, opt),
            formatMessage(cmd, 12, opt)
          ]
        })
      )
  })
})

describe('enqueue', () => {
  test('basic enqueue works', async () => {
    const options = { prefix: '' }
    const opt = getOptionsWithDefaults(options)
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = 'foobar'
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })
      .on(SendMessageCommand, { QueueUrl: qrl })
      .resolves({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    await expect(
      enqueue(qname, cmd, options)
    ).resolves.toEqual({ MD5OfMessageBody: md5, MessageId: messageId, Id: '1' })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(
        2,
        SendMessageCommand,
        Object.assign({ QueueUrl: qrl }, formatMessage(cmd, undefined, opt))
      )
  })

  test('enqueue with creation', async () => {
    const options = { dlq: false }
    const opt = getOptionsWithDefaults(options)
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const md5 = '51b0a325...39163aa0'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: 'qdone_testQueue' })
      .rejectsOnce(new QueueDoesNotExist())
      .resolves({ QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue' })

      .on(GetQueueUrlCommand, { QueueName: 'qdone_testQueue_failed' })
      .rejectsOnce(new QueueDoesNotExist())
      .resolves({ QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue_failed' })

      .on(CreateQueueCommand)
      .resolvesOnce({ QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue_failed' })
      .resolvesOnce({ QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue' })

      .on(GetQueueAttributesCommand, { QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue_failed' })
      .resolves({
        Attributes: {
          CreatedTimestamp: '1442426968',
          DelaySeconds: '0',
          LastModifiedTimestamp: '1442426968',
          MaximumMessageSize: '262144',
          MessageRetentionPeriod: '345600',
          QueueArn: 'arn:aws:sqs:us-east-1:123456789101:qdone_testQueue_failed',
          ReceiveMessageWaitTimeSeconds: '0',
          VisibilityTimeout: '30'
        }
      })

      .on(SendMessageCommand)
      .resolvesOnce({
        MD5OfMessageBody: md5,
        MessageId: messageId
      })

    await expect(
      enqueue('testQueue', 'true', options)
    ).resolves.toEqual({ MD5OfMessageBody: md5, MessageId: messageId })

    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: 'qdone_testQueue' })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: 'qdone_testQueue_failed' })
    expect(sqsMock).toHaveReceivedNthCommandWith(3, CreateQueueCommand, {
      QueueName: 'qdone_testQueue_failed',
      Attributes: {
        DelaySeconds: '120',
        MessageRetentionPeriod: opt.messageRetentionPeriod + ''
      }
    })
    expect(sqsMock).toHaveReceivedNthCommandWith(4, GetQueueAttributesCommand, {
      QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue_failed',
      AttributeNames: ['All']
    })
    expect(sqsMock).toHaveReceivedNthCommandWith(5, CreateQueueCommand, {
      QueueName: 'qdone_testQueue',
      Attributes: {
        MessageRetentionPeriod: opt.messageRetentionPeriod + '',
        RedrivePolicy: JSON.stringify({
          deadLetterTargetArn: 'arn:aws:sqs:us-east-1:123456789101:qdone_testQueue_failed',
          maxReceiveCount: 1
        })
      }
    })
    expect(sqsMock).toHaveReceivedNthCommandWith(6, SendMessageCommand, {
      QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue',
      MessageBody: 'true'
    })
  })

  test('should print traceback and exit 1 with error', async () => {
    const options = { dlq: false }
    const err = new Error('Queue cannot be created.')
    err.name = 'SomeOtherError'
    err.Code = 'AWS.SimpleQueueService.SomeOtherError'
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: 'qdone_testQueue' })
      .rejectsOnce(new QueueDoesNotExist())
      .resolvesOnce({ QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue' })
      .on(GetQueueUrlCommand, { QueueName: 'qdone_testQueue_failed' })
      .rejectsOnce(new QueueDoesNotExist())
      .resolvesOnce({ QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue_failed' })
      .on(GetQueueUrlCommand, { QueueName: 'qdone_testQueue_dead' })
      .rejectsOnce(new QueueDoesNotExist())
      .resolvesOnce({ QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue_dead' })
      .on(CreateQueueCommand)
      .rejects(err)
      .on(GetQueueAttributesCommand, { QueueUrl: 'https://q.amazonaws.com/123456789101/qdone_testQueue_failed' })
      .resolvesOnce({
        Attributes: {
          CreatedTimestamp: '1442426968',
          DelaySeconds: '0',
          LastModifiedTimestamp: '1442426968',
          MaximumMessageSize: '262144',
          MessageRetentionPeriod: '345600',
          QueueArn: 'arn:aws:sqs:us-east-1:123456789101:qdone_testQueue_failed',
          ReceiveMessageWaitTimeSeconds: '0',
          VisibilityTimeout: '30'
        }
      })
      .on(SendMessageCommand)
      .resolvesOnce({
        MD5OfMessageAttributes: '00484c68...59e48f06',
        MD5OfMessageBody: '51b0a325...39163aa0',
        MessageId: 'da68f62c-0c07-4bee-bf5f-7e856EXAMPLE'
      })
    await expect(
      enqueue('testQueue', 'true', options)
    ).rejects.toThrow('cannot be created')
  })
})

describe('enqueueBatch', () => {
  test('reports a recently deleted queue without retrying creation or exposing the SDK message', async () => {
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock.on(GetQueueUrlCommand).rejects(new QueueDoesNotExist({}))
      .on(CreateQueueCommand).rejects(new QueueDeletedRecently({ message: 'private-queue-detail' }))

    const err = await enqueueBatch([{ queue: 'jobs', command: 'private-command' }], { fifo: true, dlq: true })
      .catch(error => error)

    expect(err).toBeInstanceOf(EnqueueAcceptanceError)
    expect(err.failure).toEqual({ phase: 'queue-prepare', code: 'QueueDeletedRecently' })
    expect(err.message).toContain('queue-prepare (QueueDeletedRecently)')
    expect(err.outcomes).toEqual([{ Id: '0', status: 'notAttempted' }])
    expect(err.stack + JSON.stringify(err)).not.toMatch(/private-queue-detail|private-command/)
    expect(sqsMock).toHaveReceivedCommandTimes(CreateQueueCommand, 1)
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 0)
  })

  test.each([
    ['CredentialsProviderError', undefined, 'CredentialsProviderError'],
    ['SecretConnectionName', 'redis://user:password@private.invalid', 'Error']
  ])('retains every unattempted input and safe setup diagnostics for %s', async (name, code, expectedCode) => {
    const secret = 'private request redis://user:password@private.invalid'
    const original = Object.assign(new Error(secret), { name, code })
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock.on(GetQueueUrlCommand).rejects(original)

    const err = await enqueueBatch([
      { queue: 'queue-one', command: 'private-first-command' },
      { queue: 'queue-two', command: 'private-second-command' }
    ], { prefix: '', sendRetries: 1 }).catch(error => error)

    expect(err).toBeInstanceOf(EnqueueAcceptanceError)
    expect(err).toMatchObject({
      failure: { phase: 'queue-prepare', code: expectedCode },
      numFlushed: 0,
      results: [],
      outcomes: [{ Id: '0', status: 'notAttempted' }, { Id: '1', status: 'notAttempted' }]
    })
    expect(err.cause).toBeUndefined()
    expect(err.message).toContain(expectedCode)
    expect(err.stack + JSON.stringify(err)).not.toMatch(/private\.invalid|password|private-(first|second)-command|SecretConnectionName/)
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 0)
  })

  test('stops later tail chunks but waits for a peer send already in progress', async () => {
    let enter
    const started = new Promise(resolve => { enter = resolve })
    let release
    const broker = new Promise(resolve => { release = resolve })
    let recordThrow
    const threw = new Promise(resolve => { recordThrow = resolve })
    const command = 'x'.repeat(140000)
    let sizeChecks = 0
    const malformed = {
      toJSON () {
        if (++sizeChecks === 1) return command
        recordThrow()
        throw new TypeError('private unexpected preparation detail')
      }
    }
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock.on(GetQueueUrlCommand).callsFake(({ QueueName }) => ({ QueueUrl: 'https://sqs.example.invalid/' + QueueName }))
    sqsMock.on(SendMessageBatchCommand).callsFake(async ({ QueueUrl, Entries }) => {
      if (QueueUrl.endsWith('/held')) {
        enter()
        await broker
      } else {
        await started
      }
      return { Successful: Entries.map(({ Id }) => ({ Id, MessageId: 'ack-' + Id })) }
    })

    let settled = false
    const result = enqueueBatch([
      { queue: 'malformed', command },
      { queue: 'malformed', command: malformed },
      { queue: 'held', command },
      { queue: 'held', command }
    ], { prefix: '', sendRetries: 1 }).then(
      value => { settled = true; return value },
      error => { settled = true; return error }
    )
    try {
      await threw
      await jest.advanceTimersByTimeAsync(0)
      expect(settled).toBe(false)
    } finally {
      release()
    }
    const err = await result
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 2)
    expect(err).toBeInstanceOf(EnqueueAcceptanceError)
    expect(err).toMatchObject({
      failure: { phase: 'tail-flush', code: 'TypeError' },
      outcomes: [
        { Id: '0', status: 'accepted', MessageId: 'ack-0' },
        { Id: '1', status: 'notAttempted' },
        { Id: '2', status: 'accepted', MessageId: 'ack-2' },
        { Id: '3', status: 'notAttempted' }
      ],
      numFlushed: 2,
      results: [{ Id: '0', MessageId: 'ack-0' }, { Id: '2', MessageId: 'ack-2' }]
    })
    expect(err.cause).toBeUndefined()
    expect(err.stack + JSON.stringify(err)).not.toContain('private unexpected preparation detail')
  })

  test('waits for every started entry confirmation if another entry settlement throws', async () => {
    let markHeld
    const confirmHeld = new Promise(resolve => { markHeld = resolve })
    let release
    const confirm = new Promise(resolve => { release = resolve })
    const redis = {
      async eval (script, _keyCount, _key, _token, value) {
        if (!script.includes('local key, token, messageId')) return ['claimed']
        if (value === 'held-peer') {
          markHeld()
          await confirm
        }
        return 1
      },
      async quit () {}
    }
    let markThrown
    const loggerThrew = new Promise(resolve => { markThrown = resolve })
    const log = jest.spyOn(console, 'error').mockImplementation(message => {
      if (message.includes('broken-log')) {
        markThrown()
        throw new Error('private exception detail from logging sink')
      }
    })
    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock.on(GetQueueUrlCommand).resolves({ QueueUrl: 'https://sqs.example.invalid/one' })
    sqsMock.on(SendMessageBatchCommand).resolves({
      Successful: [{ Id: '0', MessageId: 'broken-log' }, { Id: '1', MessageId: 'held-peer' }]
    })

    let settled = false
    const result = enqueueBatch([
      { queue: 'one', command: 'first synthetic entry' },
      { queue: 'one', command: 'second synthetic entry' }
    ], {
      prefix: '',
      sendRetries: 1,
      verbose: true,
      externalDedup: true,
      dedupProtocol: 'owner-v1',
      cacheUri: 'redis://fixture.invalid',
      Redis: function FixtureRedis () { return redis }
    }).then(
      value => { settled = true; return value },
      error => { settled = true; return error }
    )
    try {
      await Promise.all([confirmHeld, loggerThrew])
      await jest.advanceTimersByTimeAsync(0)
      expect(settled).toBe(false)
      release()
      const error = await result
      expect(error).toBeInstanceOf(EnqueueAcceptanceError)
      expect(error.failure).toEqual({ phase: 'entry-settle', code: 'Error' })
      expect(error.outcomes.map(({ Id, status }) => [Id, status])).toEqual([['0', 'accepted'], ['1', 'accepted']])
      expect(error.results.map(({ MessageId }) => MessageId)).toEqual(['broken-log', 'held-peer'])
      expect(error.stack).not.toContain('private exception detail')
    } finally {
      release()
      await result
      log.mockRestore()
      await resetCache()
    }
  })

  test('basic enqueueBatch works', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const opt = getOptionsWithDefaults({ prefix: '', uuidFunction: () => messageId })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const md5 = 'foobar'
    const pairs = [
      { queue: qname, command: cmd },
      { queue: qname, command: cmd }
    ]
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolves({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' }
        ]
      })
    await expect(
      enqueueBatch(pairs, opt)
    ).resolves.toEqual({
      numFlushed: 2,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' }
      ]
    })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(2, SendMessageBatchCommand, {
        QueueUrl: qrl,
        Entries: [
          { MessageBody: cmd, Id: '0' },
          { MessageBody: cmd, Id: '1' }
        ]
      })
  })

  test('enqueueBatch with per-message delay works', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const opt = getOptionsWithDefaults({ prefix: '', uuidFunction: () => messageId })
    const qname = 'testqueue'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const md5 = 'foobar'
    const pairs = [
      { queue: qname, command: cmd, messageOptions: { delay: 30 } },
      { queue: qname, command: cmd, messageOptions: { delay: 60 } }
    ]
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolves({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' }
        ]
      })
    await expect(
      enqueueBatch(pairs, opt)
    ).resolves.toEqual({
      numFlushed: 2,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' }
      ]
    })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(2, SendMessageBatchCommand, {
        QueueUrl: qrl,
        Entries: [
          { MessageBody: cmd, Id: '0', DelaySeconds: 30 },
          { MessageBody: cmd, Id: '1', DelaySeconds: 60 }
        ]
      })
  })

  test('test/fixtures/test-unique01-x24.batch', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const opt = getOptionsWithDefaults({ prefix: '', uuidFunction: () => messageId })
    const qname = 'test'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const md5 = 'foobar'

    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '2' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '3' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '4' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '5' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '6' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '7' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '8' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '9' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '10' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '11' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '12' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '13' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '14' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '15' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '16' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '17' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '18' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '19' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '20' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '21' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '22' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '23' }
        ]
      })

    const pairs = await loadBatchFiles(['test/fixtures/test-unique01-x24.batch'])
    expect(pairs).toEqual(Array(24).fill({ command: 'true', queue: 'test' }))

    await expect(enqueueBatch(pairs, opt)).resolves.toEqual({
      numFlushed: 24,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' },
        { MessageId: messageId, Id: '2' },
        { MessageId: messageId, Id: '3' },
        { MessageId: messageId, Id: '4' },
        { MessageId: messageId, Id: '5' },
        { MessageId: messageId, Id: '6' },
        { MessageId: messageId, Id: '7' },
        { MessageId: messageId, Id: '8' },
        { MessageId: messageId, Id: '9' },
        { MessageId: messageId, Id: '10' },
        { MessageId: messageId, Id: '11' },
        { MessageId: messageId, Id: '12' },
        { MessageId: messageId, Id: '13' },
        { MessageId: messageId, Id: '14' },
        { MessageId: messageId, Id: '15' },
        { MessageId: messageId, Id: '16' },
        { MessageId: messageId, Id: '17' },
        { MessageId: messageId, Id: '18' },
        { MessageId: messageId, Id: '19' },
        { MessageId: messageId, Id: '20' },
        { MessageId: messageId, Id: '21' },
        { MessageId: messageId, Id: '22' },
        { MessageId: messageId, Id: '23' }
      ]
    })

    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueUrlCommand, 1)
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 3)
  })

  test('test/fixtures/test-unique01-x24.batch with single group-id', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const opt = getOptionsWithDefaults({ prefix: '', fifo: true, groupId: 1, uuidFunction: () => messageId })
    const qname = 'test.fifo'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const md5 = 'foobar'

    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '2' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '3' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '4' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '5' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '6' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '7' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '8' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '9' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '10' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '11' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '12' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '13' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '14' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '15' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '16' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '17' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '18' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '19' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '20' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '21' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '22' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '23' }
        ]
      })

    const pairs = await loadBatchFiles(['test/fixtures/test-unique01-x24.batch'])
    expect(pairs).toEqual(Array(24).fill({ command: 'true', queue: 'test' }))

    await expect(enqueueBatch(pairs, opt)).resolves.toEqual({
      numFlushed: 24,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' },
        { MessageId: messageId, Id: '2' },
        { MessageId: messageId, Id: '3' },
        { MessageId: messageId, Id: '4' },
        { MessageId: messageId, Id: '5' },
        { MessageId: messageId, Id: '6' },
        { MessageId: messageId, Id: '7' },
        { MessageId: messageId, Id: '8' },
        { MessageId: messageId, Id: '9' },
        { MessageId: messageId, Id: '10' },
        { MessageId: messageId, Id: '11' },
        { MessageId: messageId, Id: '12' },
        { MessageId: messageId, Id: '13' },
        { MessageId: messageId, Id: '14' },
        { MessageId: messageId, Id: '15' },
        { MessageId: messageId, Id: '16' },
        { MessageId: messageId, Id: '17' },
        { MessageId: messageId, Id: '18' },
        { MessageId: messageId, Id: '19' },
        { MessageId: messageId, Id: '20' },
        { MessageId: messageId, Id: '21' },
        { MessageId: messageId, Id: '22' },
        { MessageId: messageId, Id: '23' }
      ]
    })

    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueUrlCommand, 1)
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 3)
  })

  test('test/fixtures/test-unique01-x24.batch with unique group-id per message', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const opt = getOptionsWithDefaults({ prefix: '', fifo: true, groupIdPerMessage: true, uuidFunction: () => messageId })
    const qname = 'test.fifo'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const md5 = 'foobar'

    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '2' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '3' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '4' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '5' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '6' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '7' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '8' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '9' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '10' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '11' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '12' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '13' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '14' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '15' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '16' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '17' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '18' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '19' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '20' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '21' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '22' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '23' }
        ]
      })

    const pairs = await loadBatchFiles(['test/fixtures/test-unique01-x24.batch'])
    expect(pairs).toEqual(Array(24).fill({ command: 'true', queue: 'test' }))

    await expect(enqueueBatch(pairs, opt)).resolves.toEqual({
      numFlushed: 24,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' },
        { MessageId: messageId, Id: '2' },
        { MessageId: messageId, Id: '3' },
        { MessageId: messageId, Id: '4' },
        { MessageId: messageId, Id: '5' },
        { MessageId: messageId, Id: '6' },
        { MessageId: messageId, Id: '7' },
        { MessageId: messageId, Id: '8' },
        { MessageId: messageId, Id: '9' },
        { MessageId: messageId, Id: '10' },
        { MessageId: messageId, Id: '11' },
        { MessageId: messageId, Id: '12' },
        { MessageId: messageId, Id: '13' },
        { MessageId: messageId, Id: '14' },
        { MessageId: messageId, Id: '15' },
        { MessageId: messageId, Id: '16' },
        { MessageId: messageId, Id: '17' },
        { MessageId: messageId, Id: '18' },
        { MessageId: messageId, Id: '19' },
        { MessageId: messageId, Id: '20' },
        { MessageId: messageId, Id: '21' },
        { MessageId: messageId, Id: '22' },
        { MessageId: messageId, Id: '23' }
      ]
    })

    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueUrlCommand, 1)
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 3)
  })

  test('should fail if requests share message buffers (bug suredone/suredone#9742)', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const opt = getOptionsWithDefaults({
      prefix: '',
      uuidFunction: () => messageId,
      groupId: messageId,
      deduplicationId: messageId
    })
    const qname1 = 'one'
    const qname2 = 'two'
    const qname3 = 'three.fifo'
    const qrlBase = 'https://sqs.us-east-1.amazonaws.com/foobar/'
    const qrl1 = qrlBase + qname1
    const qrl2 = qrlBase + qname2
    const qrl3 = qrlBase + qname3
    const cmd = 'sd BulkStatusModel finalizeAll'
    const sqsMock = mockClient(client)
    const md5 = 'foobar'
    const pairs = [
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname1, command: cmd },
      { queue: qname2, command: cmd },
      { queue: qname2, command: cmd },
      { queue: qname2, command: cmd },
      { queue: qname2, command: cmd },
      { queue: qname2, command: cmd }
    ]
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand)
      .callsFake(({ QueueName: qname }) => {
        return { QueueUrl: qrlBase + qname }
      })
      .on(SendMessageBatchCommand)
      .callsFake(async ({ Entries: entries, QueueUrl: qrl }) => {
        return {
          Successful: entries
            .filter(({ MessageGroupId, MessageDeduplicationId }) =>
              !(!qrl.endsWith('.fifo') && (MessageGroupId || MessageDeduplicationId))
            )
            .map(({ Id }) => ({
              Id,
              MD5OfMessageBody: md5,
              ...qrl.endsWith('.fifo')
                ? {
                    MessageId: messageId,
                    SequenceNumber: '110101010101' + Id
                  }
                : { MessageId: messageId }
            })),
          Failed: entries
            .filter(({ MessageGroupId, MessageDeduplicationId }) =>
              !qrl.endsWith('.fifo') && (MessageGroupId || MessageDeduplicationId)
            )
            .map(({ Id }) => ({
              Id, SenderFault: true, Code: 'InvalidParameterValue', Message: 'The request include parameter that is not valid for this queue type'
            }))
        }
      })
    const first = enqueueBatch(pairs, opt)
    const second = enqueueBatch(pairs.map(p => ({ queue: qname3, command: cmd })), { ...opt, fifo: true })
    await expect(first).resolves.toEqual({
      numFlushed: 15,
      results: [
        { Id: '0', MessageId: messageId },
        { Id: '1', MessageId: messageId },
        { Id: '2', MessageId: messageId },
        { Id: '3', MessageId: messageId },
        { Id: '4', MessageId: messageId },
        { Id: '5', MessageId: messageId },
        { Id: '6', MessageId: messageId },
        { Id: '7', MessageId: messageId },
        { Id: '8', MessageId: messageId },
        { Id: '9', MessageId: messageId },
        { Id: '10', MessageId: messageId },
        { Id: '11', MessageId: messageId },
        { Id: '12', MessageId: messageId },
        { Id: '13', MessageId: messageId },
        { Id: '14', MessageId: messageId }
      ]
    })
    await expect(second).resolves.toEqual({
      numFlushed: 15,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' },
        { MessageId: messageId, Id: '2' },
        { MessageId: messageId, Id: '3' },
        { MessageId: messageId, Id: '4' },
        { MessageId: messageId, Id: '5' },
        { MessageId: messageId, Id: '6' },
        { MessageId: messageId, Id: '7' },
        { MessageId: messageId, Id: '8' },
        { MessageId: messageId, Id: '9' },
        { MessageId: messageId, Id: '10' },
        { MessageId: messageId, Id: '11' },
        { MessageId: messageId, Id: '12' },
        { MessageId: messageId, Id: '13' },
        { MessageId: messageId, Id: '14' }
      ]
    })
    expect(sqsMock).toHaveReceivedNthCommandWith(1, GetQueueUrlCommand, { QueueName: qname1 })
    expect(sqsMock).toHaveReceivedNthCommandWith(2, GetQueueUrlCommand, { QueueName: qname2 })
    expect(sqsMock).toHaveReceivedNthCommandWith(3, GetQueueUrlCommand, { QueueName: qname3 })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(4, SendMessageBatchCommand, {
        QueueUrl: qrl1,
        Entries: (Array.apply(null, Array(10))).map((e, i) => formatMessage(cmd, i, opt))
      })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(5, SendMessageBatchCommand, {
        QueueUrl: qrl3,
        Entries: (Array.apply(null, Array(10))).map((e, i) => formatMessage(
          cmd,
          i,
          { ...opt, fifo: true },
          { deduplicationId: messageId, groupId: messageId }
        ))
      })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(6, SendMessageBatchCommand, {
        QueueUrl: qrl2,
        Entries: (Array.apply(null, Array(5))).map((e, i) => formatMessage(cmd, 10 + i, opt))
      })
    expect(sqsMock)
      .toHaveReceivedNthCommandWith(7, SendMessageBatchCommand, {
        QueueUrl: qrl3,
        Entries: (Array.apply(null, Array(5))).map((e, i) => formatMessage(
          cmd,
          10 + i,
          { ...opt, fifo: true },
          { deduplicationId: messageId, groupId: messageId }
        ))
      })
  })

  test('test/fixtures/test-unique01-x24.batch with individual group-ids', async () => {
    const messageId = '1e0632f4-b9e8-4f5c-a8e2-3529af1a56d6'
    const opt = getOptionsWithDefaults({ prefix: '', fifo: true, uuidFunction: () => messageId })
    const qname = 'test.fifo'
    const qrl = `https://sqs.us-east-1.amazonaws.com/foobar/${qname}`
    const md5 = 'foobar'

    const sqsMock = mockClient(client)
    setSQSClient(sqsMock)
    sqsMock
      .on(GetQueueUrlCommand, { QueueName: qname })
      .resolves({ QueueUrl: qrl })
      .on(SendMessageBatchCommand, { QueueUrl: qrl })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '0' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '1' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '2' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '3' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '4' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '5' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '6' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '7' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '8' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '9' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '10' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '11' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '12' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '13' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '14' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '15' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '16' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '17' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '18' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '19' }
        ]
      })
      .resolvesOnce({
        Successful: [
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '20' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '21' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '22' },
          { MD5OfMessageBody: md5, MessageId: messageId, Id: '23' }
        ]
      })

    const pairs = await loadBatchFiles(['test/fixtures/test-unique01-x24.batch'])
    expect(pairs).toEqual(Array(24).fill({ command: 'true', queue: 'test' }))
    for (const [index, pair] of pairs.entries()) {
      pair.groupId = index
    }

    await expect(enqueueBatch(pairs, opt)).resolves.toEqual({
      numFlushed: 24,
      results: [
        { MessageId: messageId, Id: '0' },
        { MessageId: messageId, Id: '1' },
        { MessageId: messageId, Id: '2' },
        { MessageId: messageId, Id: '3' },
        { MessageId: messageId, Id: '4' },
        { MessageId: messageId, Id: '5' },
        { MessageId: messageId, Id: '6' },
        { MessageId: messageId, Id: '7' },
        { MessageId: messageId, Id: '8' },
        { MessageId: messageId, Id: '9' },
        { MessageId: messageId, Id: '10' },
        { MessageId: messageId, Id: '11' },
        { MessageId: messageId, Id: '12' },
        { MessageId: messageId, Id: '13' },
        { MessageId: messageId, Id: '14' },
        { MessageId: messageId, Id: '15' },
        { MessageId: messageId, Id: '16' },
        { MessageId: messageId, Id: '17' },
        { MessageId: messageId, Id: '18' },
        { MessageId: messageId, Id: '19' },
        { MessageId: messageId, Id: '20' },
        { MessageId: messageId, Id: '21' },
        { MessageId: messageId, Id: '22' },
        { MessageId: messageId, Id: '23' }
      ]
    })

    expect(sqsMock).toHaveReceivedCommandTimes(GetQueueUrlCommand, 1)
    expect(sqsMock).toHaveReceivedCommandTimes(SendMessageBatchCommand, 3)
  })
})
