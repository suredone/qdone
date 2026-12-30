/**
 * Consumer implementation.
 */

import { freemem, totalmem, cpus } from 'os'
import { QueueDoesNotExist } from '@aws-sdk/client-sqs'
import chalk from 'chalk'
import Debug from 'debug'

import { SystemMonitor } from './scheduler/systemMonitor.js'
import { QueueManager } from './scheduler/queueManager.js'
import { JobExecutor } from './scheduler/jobExecutor.js'
import { getOptionsWithDefaults } from './defaults.js'
import { getSQSClient, shutdownSQSClient } from './sqs.js'
import { IntakeClosed, mayReceive, receiveCommand } from './receiveIntake.js'
import { ReceivePolicy } from './receivePolicy.js'
import { shutdownCache } from './cache.js'

const debug = Debug('qdone:consumer')

// Global flag for shutdown request
let shutdownRequested = false
const stopping = () => shutdownRequested
const shutdownCallbacks = []
let shutdownPromise
let shutdownPhase = 'running'
const shutdownStatusProviders = []
// Before processMessages() starts there is nothing to terminate; the shape matches the executor's result.
let forceTerminateActiveJobsProvider = async () => ({ attemptedJobs: 0, failedSignals: [], jobs: [] })

export function getShutdownStatus () {
  const status = { phase: shutdownPhase }
  for (const snapshot of shutdownStatusProviders) {
    for (const [name, value] of Object.entries(snapshot())) {
      const current = status[name] ?? 0
      status[name] = name === 'longestRunningMs' ? Math.max(current, value) : current + value
    }
  }
  return status
}

export function forceTerminateActiveJobs () {
  return forceTerminateActiveJobsProvider()
}

export async function requestShutdown () {
  if (shutdownPromise) return shutdownPromise

  debug('requestShutdown')
  shutdownRequested = true
  shutdownPhase = 'draining'
  // Publish the shared promise before a synchronous policy or abort handler can reenter.
  let adopt
  shutdownPromise = new Promise(resolve => { adopt = resolve })
  adopt(drain())
  return shutdownPromise

  async function drain () {
    // Start each drain now so a slow registration cannot postpone another one's cancellation.
    const start = performance.now()
    const results = await Promise.allSettled(shutdownCallbacks.map(callback => callback(start)))
    const failures = results.filter(result => result.status === 'rejected').map(result => result.reason)

    // Cache and SQS are last: callbacks drain every accepted listener/job and
    // perform the final message delete/dedup pass before either client closes.
    const resourceResults = await Promise.allSettled([
      shutdownCache(),
      shutdownSQSClient()
    ])
    failures.push(...resourceResults.filter(result => result.status === 'rejected').map(result => result.reason))
    debug('requestShutdown done')

    if (failures.length) {
      shutdownPhase = 'failed'
      throw new AggregateError(failures, 'qdone shutdown failed')
    }
    shutdownPhase = 'complete'
  }
}

export async function getMessages (qrl, opt, maxMessages, abortSignal) {
  const params = {
    AttributeNames: ['All'],
    MaxNumberOfMessages: maxMessages,
    MessageAttributeNames: ['All'],
    QueueUrl: qrl,
    VisibilityTimeout: 120,
    WaitTimeSeconds: opt.waitTime
  }
  const response = await getSQSClient().send(receiveCommand(params, opt, stopping), { abortSignal })
  // debug('ReceiveMessage response', response)
  return response.Messages || []
}

//
// Consumer
//
export async function processMessages (queues, callback, options) {
  // A signal can arrive after handlers are installed but before the consumer
  // starts. Do not construct monitors/managers against clients that shutdown
  // has already closed.
  if (shutdownRequested) return shutdownPromise

  debug({ options })
  const opt = getOptionsWithDefaults(options)
  const policy = new ReceivePolicy(opt, options ?? {})
  debug('processMessages', { queues, callback, options, opt, argv: process.argv })

  let lastLatency = 10
  const systemMonitor = new SystemMonitor(latency => {
    const percentDifference = 100 * Math.abs(lastLatency - latency) / lastLatency
    if (percentDifference > 10 && opt.verbose) {
      console.error(chalk.blue('Latency:', Math.round(latency), 'ms'))
    }
    lastLatency = latency
  })
  const jobExecutor = new JobExecutor(opt)
  forceTerminateActiveJobsProvider = () => jobExecutor.forceTerminateActiveJobs()
  const queueManager = new QueueManager(opt, queues, 10)
  const cores = cpus().length
  // debug({ systemMonitor, jobExecutor, queueManager })

  // This delay function keeps a timeout reference around so it can be
  // cancelled at shutdown
  let delayTimeout
  let resolveDelay
  const delay = (ms) => new Promise(resolve => {
    resolveDelay = resolve
    delayTimeout = setTimeout(resolve, ms)
  })

  const listenPromises = new Set()
  const receiveControllers = new Map()
  shutdownStatusProviders.push(() => ({
    listeners: listenPromises.size,
    receives: receiveControllers.size,
    cancelledReceives: policy.cancelled,
    ...jobExecutor.shutdownStatus()
  }))

  shutdownCallbacks.push(async start => {
    clearTimeout(delayTimeout)
    resolveDelay?.()
    systemMonitor.shutdown()

    // Stop discovery and new receives. An opted-in worker drains requests already
    // sent to SQS because aborting locally cannot undo an accepted delivery.
    const queueShutdown = queueManager.shutdown()
    const timer = policy.stop(receiveControllers, start)

    const queueResult = await Promise.allSettled([queueShutdown])
    const listenerResults = await Promise.allSettled([...listenPromises])
    clearTimeout(timer)
    const listenerFailures = listenerResults.filter(result => result.status === 'rejected')
    for (const failure of listenerFailures) debug('listen failed during shutdown', failure.reason)

    // Listener promises encompass callback execution, including FIFO waits.
    // The executor then performs its final delete/dedup maintenance pass.
    await jobExecutor.shutdown()

    const failures = queueResult.filter(result => result.status === 'rejected').map(result => result.reason)
    failures.push(...listenerFailures.map(result => result.reason))
    if (failures.length) throw new AggregateError(failures, 'qdone consumer drain failed')

    debug({ queueManager: 'done', listeners: 'done', jobExecutor: 'done', systemMonitor: 'done' })
  })

  // Keep track of how many messages could be returned from each queue
  const activeQrls = new Map()
  const listeningQrls = new Set()
  let maxReturnCount = 0
  const listen = async (qname, qrl, maxMessages, receiveOptions) => {
    if (opt.verbose) {
      console.error(chalk.blue('Listening on: '), qname)
    }
    // Receive reservations transfer to registered jobs once, including queue
    // ownership so an older batch cannot release a newer pending receive.
    maxReturnCount += maxMessages
    let reservedMessages = maxMessages
    /** @returns {void} */
    const releaseReceiveReservation = () => {
      if (!reservedMessages) return
      maxReturnCount -= reservedMessages
      reservedMessages = 0
      listeningQrls.delete(qrl)
    }
    const wakeAtStart = queueManager.wakeIds.get(qrl)
    listeningQrls.add(qrl)
    const receiveController = new AbortController()
    receiveControllers.set(receiveController, qname)
    try {
      const { signal } = receiveController
      const messages = await policy.wait(getMessages(qrl, receiveOptions, maxMessages, signal), signal)
      receiveControllers.delete(receiveController)
      if (signal.aborted) return
      if (shutdownRequested && !policy.canDrain(qname)) {
        policy.cancelled++
        return
      }

      if (messages.length) {
        activeQrls.set(qrl, (activeQrls.get(qrl) || 0) + 1)
        const execution = jobExecutor.executeJobs(messages, callback, qname, qrl)
        // Registered waiting/running jobs now own the received capacity.
        releaseReceiveReservation()
        try {
          await execution
        } finally {
          const count = activeQrls.get(qrl) - 1
          if (count) activeQrls.set(qrl, count)
          else activeQrls.delete(qrl)
        }
        queueManager.updateIcehouse(qrl, false)
      } else {
        // A send may have woken the queue while this poll was already returning empty.
        const currentWake = queueManager.wakeIds.get(qrl)
        if (!currentWake || currentWake === wakeAtStart) queueManager.updateIcehouse(qrl, true)
      }
    } catch (e) {
      if (e instanceof IntakeClosed) {
        if (shutdownRequested && !receiveController.signal.aborted) policy.cancelled++
        return
      }
      // Retain the original receive/execute-error backoff even with an empty-receive cap.
      // Back off through the icehouse and swallow it. listen() is called
      // fire-and-forget, so rethrowing surfaces as an unhandled rejection (which
      // a lenient global handler may not even crash on). QueueDoesNotExist is an
      // expected, benign result of idle-queue GC, so it stays quiet.
      queueManager.updateIcehouse(qrl, true, true)
      const expectedShutdownAbort = shutdownRequested && (e?.name === 'AbortError' || e?.name === 'TimeoutError')
      if (!(e instanceof QueueDoesNotExist) && !expectedShutdownAbort && !opt.disableLog) {
        console.log(JSON.stringify({
          event: 'RECEIVE_ERROR',
          timestamp: new Date(),
          queue: qname,
          qrl,
          errorName: e?.name,
          errorMessage: e?.message
        }))
      }
    } finally {
      // Always release the accounting, whatever happened above.
      receiveControllers.delete(receiveController)
      releaseReceiveReservation()
    }
  }

  const scheduleListen = (qname, qrl, maxMessages, receiveOptions) => {
    const listenPromise = listen(qname, qrl, maxMessages, receiveOptions)
    listenPromises.add(listenPromise)
    listenPromise.finally(() => listenPromises.delete(listenPromise)).catch(e => {
      debug('unexpected listen rejection', e)
    })
  }

  if (opt.verbose) {
    function printUrls () {
      console.error({ activeQrls, listeningQrls })
      if (!shutdownRequested) setTimeout(printUrls, 2000)
    }
    printUrls()
  }

  while (!shutdownRequested) { // eslint-disable-line
    // Figure out how we are running
    const runningJobs = jobExecutor.runningJobCount()
    const activeJobs = jobExecutor.activeJobCount()
    const allowedJobs = Math.max(0, opt.maxConcurrentJobs - maxReturnCount - activeJobs)

    // Latency
    const maxLatency = 100
    const latency = systemMonitor.getLatency() || 10
    const latencyFactor = 1 - Math.abs(Math.min(latency / maxLatency, 1)) // 0 if latency is at max, 1 if latency 0

    // Memory
    const freeMemory = freemem()
    const totalMemory = totalmem()
    const memoryThreshold = totalMemory * opt.maxMemoryPercent / 100
    const freememThreshold = totalMemory - memoryThreshold
    const remainingMemory = Math.max(0, freeMemory - freememThreshold)
    const freememFactor = Math.min(1, Math.max(0, remainingMemory / memoryThreshold))

    // Load
    const oneMinuteLoad = systemMonitor.getLoad()
    const loadPerCore = oneMinuteLoad / cores
    const loadFactor = 1 - Math.min(1, Math.max(0, loadPerCore / 3))

    const overallFactor = Math.min(latencyFactor, freememFactor, loadFactor)
    // A fully idle worker can otherwise round positive capacity away indefinitely.
    const idleSlot = activeJobs === 0 && maxReturnCount === 0 && allowedJobs > 0 && overallFactor > 0 ? 1 : 0
    const targetJobs = Math.max(idleSlot, Math.round(allowedJobs * overallFactor))
    let jobsLeft = targetJobs

    if (opt.verbose) {
      console.error({ maxConcurrentJobs: opt.maxConcurrentJobs, maxReturnCount, activeJobs, runningJobs, allowedJobs, maxLatency, latencyFactor, freememFactor, loadFactor, overallFactor, targetJobs })
    }
    for (const { qname, qrl } of queueManager.getPairs()) {
      // const qcount = jobExecutor.runningJobCountForQueue(qname)
      // console.log({ evaluating: { qname, qrl, qcount, jobsLeft, activeQrlsHasQrl: activeQrls.has(qrl) } })
      if (jobsLeft <= 0 || !mayReceive(opt, stopping)) break
      if (listeningQrls.has(qrl)) continue
      const selected = policy.select(opt, qname)
      if (!selected || shutdownRequested) continue
      const maxMessages = Math.min(selected.limit, jobsLeft)
      scheduleListen(qname, qrl, maxMessages, selected.options)
      jobsLeft -= maxMessages
      // debug({ listenedTo: { qname, maxMessages, jobsLeft } })
    }
    if (!shutdownRequested) await delay(300)
  }
  if (shutdownPromise) await shutdownPromise
  debug('after all')
}
