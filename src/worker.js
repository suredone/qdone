/**
 * Implementation for the worker that pulls jobs from queue and executes them.
 */

import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  QueueDoesNotExist
} from '@aws-sdk/client-sqs'
import { IntakeClosed, mayReceive, receiveCommand } from './receiveIntake.js'
import { exec } from 'child_process' // node:child_process
import treeKill from 'tree-kill'
import chalk from 'chalk'
import Debug from 'debug'

import { dedupSuccessfullyProcessed } from './dedup.js'
import { normalizeQueueName, getQnameUrlPairs } from './qrlCache.js'
import { getOptionsWithDefaults } from './defaults.js'
import { cheapIdleCheck } from './idleQueues.js'
import { getSQSClient } from './sqs.js'

const debug = Debug('qdone:worker')

// Global flag for shutdown request
let shutdownRequested = false
const stopping = () => shutdownRequested

export function requestShutdown () {
  shutdownRequested = true
}

function maintainReceipt (job, qname, qrl, opt, requestedAt) {
  const { MessageId: messageId, ReceiptHandle: receiptHandle } = job
  const controller = new AbortController()
  const started = performance.now()
  let timeout = 30
  let visibilityUntil = started + timeout * 1000
  let lost = false
  let timer = setTimeout(renew, timeout * 500)

  function retire (code) {
    if (lost) return
    lost = true
    if (!opt.disableLog) {
      console.log(JSON.stringify({ event: 'SERIAL_RECEIPT_LOST', timestamp: new Date(), queue: qname, messageId, code }))
    }
  }

  function ownsReceipt () {
    if (job.MessageId !== messageId || job.ReceiptHandle !== receiptHandle) retire('Superseded')
    return !lost
  }

  function stop () {
    clearTimeout(timer)
    controller.abort()
  }

  async function renew () {
    if (controller.signal.aborted || !ownsReceipt()) return
    const now = performance.now()
    // Budget from before the receive, leaving transit time at the broker ceiling.
    const brokerSeconds = 12 * 60 * 60 - (now - requestedAt) / 1000 - 5
    const commandSeconds = opt.killAfter - (now - started) / 1000
    const remaining = Math.floor(Math.min(brokerSeconds, commandSeconds))
    timeout = Math.min(timeout * 2, remaining)
    if (!(timeout > 0) || now + timeout * 1000 <= visibilityUntil) return

    try {
      await getSQSClient().send(new ChangeMessageVisibilityCommand({
        QueueUrl: qrl,
        ReceiptHandle: receiptHandle,
        VisibilityTimeout: timeout
      }), { abortSignal: controller.signal })
      if (controller.signal.aborted || !ownsReceipt()) return
      // A slow reply must not postpone renewal beyond a lease that began at dispatch.
      visibilityUntil = now + timeout * 1000
      if (timeout < remaining) timer = setTimeout(renew, Math.max(0, now + timeout * 500 - performance.now()))
    } catch (err) {
      if (controller.signal.aborted) return
      if (err?.name === 'ReceiptHandleIsInvalid' || err?.name === 'MessageNotInflight') retire(err.name)
      else if (opt.verbose) console.error(chalk.red('  failed to extend job'))
    }
  }

  return { stop, ownsReceipt, receiptHandle }
}

//
// Actually run the subprocess job
//
export async function executeJob (job, qname, qrl, opt, requestedAt = performance.now()) {
  debug('executeJob', job)
  const cmd = 'nice ' + job.Body
  if (opt.archive) {
    await getSQSClient().send(new DeleteMessageCommand({
      QueueUrl: qrl,
      ReceiptHandle: job.ReceiptHandle
    }))
    console.log(cmd)
    return { noJobs: 0, jobsSucceeded: 1, jobsFailed: 0 }
  }
  if (opt.verbose) console.error(chalk.blue('  Executing job command:'), cmd)

  const receipt = maintainReceipt(job, qname, qrl, opt, requestedAt)
  const success = { noJobs: 0, jobsSucceeded: 1, jobsFailed: 0 }

  // NOTE: Due to #25 we cannot rely on child_process.exec's timeout option because
  // it does not seem to work for child processes of the shell, so we'll create our
  // own timeout and use tree-kill to catch all of the child processes.

  let child, sigKillTimeout
  function killTree () {
    debug('killTree', child.pid)
    treeKill(child.pid, 'SIGTERM')
    setTimeout(function () {
      sigKillTimeout = treeKill(child.pid, 'SIGKILL')
    }, 1000)
  }
  const treeKiller = setTimeout(killTree, opt.killAfter * 1000)
  debug({ treeKiller: opt.killAfter * 1000, date: Date.now() })

  // Build environment with SQS message attributes for child process
  const env = {
    ...process.env,
    QDONE_QUEUE_NAME: qname,
    SQS_MESSAGE_ID: job.MessageId || '',
    SQS_RECEIVE_COUNT: job.Attributes?.ApproximateReceiveCount || '1',
    SQS_SENT_TIMESTAMP: job.Attributes?.SentTimestamp || '',
    SQS_FIRST_RECEIVE_TIMESTAMP: job.Attributes?.ApproximateFirstReceiveTimestamp || '',
    SQS_MESSAGE_GROUP_ID: job.Attributes?.MessageGroupId || ''
  }

  try {
    // Success path for job execution
    const { stdout, stderr } = await new Promise(function (resolve, reject) {
      child = exec(cmd, { env }, function (err, stdout, stderr) {
        receipt.stop()
        if (err) {
          err.stdout = stdout
          err.stderr = stderr
          reject(err)
        } else resolve({ stdout, stderr })
      })
    })

    debug('exec.then', Date.now())
    clearTimeout(treeKiller)
    clearTimeout(sigKillTimeout)
    if (opt.verbose) {
      console.error(chalk.green('  SUCCESS'))
      if (stdout) console.error(chalk.blue('  stdout: ') + stdout)
      if (stderr) console.error(chalk.blue('  stderr: ') + stderr)
      console.error(chalk.blue('  cleaning up (removing job) ...'))
    }
    if (!receipt.ownsReceipt()) return { ...success, unsettledReceipts: 1 }
    await getSQSClient().send(new DeleteMessageCommand({
      QueueUrl: qrl,
      ReceiptHandle: receipt.receiptHandle
    }))

    if (opt.verbose) {
      console.error(chalk.blue('  done'))
      console.error()
    }

    // The caller may have replaced the delivery while its delete was in flight.
    if (!receipt.ownsReceipt()) return { ...success, unsettledReceipts: 1 }
    await dedupSuccessfullyProcessed(job, opt)
    return success
  } catch (err) {
    // Fail path for job execution
    debug('exec.catch')
    receipt.stop()
    clearTimeout(treeKiller)
    clearTimeout(sigKillTimeout)
    const failure = { noJobs: 0, jobsSucceeded: 0, jobsFailed: 1 }
    if (!receipt.ownsReceipt()) {
      if (!opt.disableLog) console.log(JSON.stringify({ event: 'JOB_FAILED', timestamp: new Date(), unsettledReceipt: true }))
      return { ...failure, unsettledReceipts: 1 }
    }
    if (opt.verbose) {
      const { code, signal, stdout, stderr } = err
      console.error(chalk.red('  FAILED'))
      if (code) console.error(chalk.blue('  code  : ') + code)
      if (signal) console.error(chalk.blue('  signal: ') + signal)
      if (stdout) console.error(chalk.blue('  stdout: ') + stdout)
      if (stderr) console.error(chalk.blue('  stderr: ') + stderr)
      console.error(chalk.blue('  error : ') + err)
    } else {
      // Production error logging
      console.log(JSON.stringify({
        event: 'JOB_FAILED',
        timestamp: new Date(),
        job: job.MessageId,
        command: job.Body,
        exitCode: err.code || err.code || undefined,
        killSignal: err.signal || undefined,
        stderr: err.stderr,
        stdout: err.stdout,
        errorMessage: err.toString().split('\n').slice(1).join('\n').trim() || undefined
      }))
    }
    return failure
  }
}

//
// Pull work off of a single queue
//
export async function pollForJobs (qname, qrl, opt) {
  debug('pollForJobs')
  if (!mayReceive(opt, stopping)) return { paused: true }
  const params = {
    AttributeNames: ['All'],
    MaxNumberOfMessages: 1,
    MessageAttributeNames: ['All'],
    QueueUrl: qrl,
    VisibilityTimeout: 30,
    WaitTimeSeconds: opt.waitTime
  }
  const requestedAt = performance.now()
  let response
  try {
    response = await getSQSClient().send(receiveCommand(params, opt, stopping))
  } catch (error) {
    if (error instanceof IntakeClosed) return { paused: true }
    throw error
  }
  debug('sqs.receiveMessage.then', response)
  if (shutdownRequested && !opt.drainPendingReceives && !opt.receivePermit) {
    return { noJobs: 0, jobsSucceeded: 0, jobsFailed: 0 }
  }
  if (response.Messages?.length) {
    const job = response.Messages[0]
    if (opt.verbose) console.error(chalk.blue('  Found job ' + job.MessageId))
    return executeJob(job, qname, qrl, opt, requestedAt)
  } else {
    return { noJobs: 1, jobsSucceeded: 0, jobsFailed: 0 }
  }
}

//
// Resolve queues for listening loop listen
//
export async function listen (queues, options) {
  const opt = getOptionsWithDefaults(options)
  if (shutdownRequested) return { noJobs: 0, jobsSucceeded: 0, jobsFailed: 0 }
  if (!mayReceive(opt, stopping)) return { paused: true }
  debug({ opt, options })
  // Function to listen to all queues in order
  async function oneRound (queues) {
    const stats = { noJobs: 0, jobsSucceeded: 0, jobsFailed: 0 }
    for (const { qname, qrl } of queues) {
      if (shutdownRequested) return stats
      if (opt.verbose) {
        console.error(
          chalk.blue('Looking for work on ') +
          qname.slice(opt.prefix.length) +
          chalk.blue(' (' + qrl + ')')
        )
      }
      try {
        // Aggregate the results
        const result = await pollForJobs(qname, qrl, opt)
        if (result.paused) return { ...stats, paused: true }
        const { noJobs, jobsSucceeded, jobsFailed } = result
        stats.noJobs += noJobs
        stats.jobsFailed += jobsFailed
        stats.jobsSucceeded += jobsSucceeded
        if (result.unsettledReceipts) stats.unsettledReceipts = (stats.unsettledReceipts || 0) + result.unsettledReceipts
      } catch (e) {
        if (e instanceof QueueDoesNotExist) {
          if (opt.verbose) {
            console.error(
              chalk.yellow('Warning: Queue ') +
              qname.slice(opt.prefix.length) +
              chalk.yellow(' does not exist.')
            )
          }
        } else {
          throw e
        }
      }
    }
    if (!shutdownRequested && !mayReceive(opt, stopping)) stats.paused = true
    return stats
  }

  // Start processing
  if (opt.verbose) console.error(chalk.blue('Resolving queues: ') + queues.join(' '))
  const qnames = queues.map(queue => normalizeQueueName(queue, opt))
  const pairs = await getQnameUrlPairs(qnames, opt)

  // Figure out which pairs are active
  const activePairs = []
  if (opt.activeOnly) {
    debug({ pairsBeforeCheck: pairs })
    await Promise.all(pairs.map(async pair => {
      const { result: { idle } } = await cheapIdleCheck(pair.qname, pair.qrl, opt)
      if (!idle) activePairs.push(pair)
    }))
  }

  // Finished resolving
  debug('getQnameUrlPairs.then')
  if (opt.verbose) {
    console.error(chalk.blue('  done'))
    console.error()
  }

  // Figure out which queues we want to listen on, choosing between active and
  // all, filtering out failed queues if the user wants that
  const selectedPairs = (opt.activeOnly ? activePairs : pairs)
    .filter(({ qname }) => {
      const baseName = qname.endsWith('.fifo') ? qname.slice(0, -5) : qname
      const isFailQueue = baseName.endsWith(opt.failSuffix)
      const isDeadQueue = baseName.endsWith(opt.dlqSuffix)
      return (opt.includeFailed || !isFailQueue) && (opt.includeDead || !isDeadQueue)
    })

  // But only if we have queues to listen on
  if (selectedPairs.length) {
    if (opt.verbose) {
      console.error(chalk.blue('Listening to queues (in this order):'))
      console.error(selectedPairs.map(({ qname, qrl }) =>
        '  ' + qname.slice(opt.prefix.length) + chalk.blue(' - ' + qrl)
      ).join('\n'))
      console.error()
    }
    return oneRound(selectedPairs)
  }

  // Otherwise, let caller know
  if (!shutdownRequested && !mayReceive(opt, stopping)) return { paused: true }
  return 'noQueues'
}

debug('loaded')
