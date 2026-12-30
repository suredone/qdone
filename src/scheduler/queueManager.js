/**
 * Component to manange what queues are being listened to and in what order.
 */

import chalk from 'chalk'
import Debug from 'debug'

import { normalizeQueueName, getQnameUrlPairs } from '../qrlCache.js'
import { cheapIdleCheck } from '../idleQueues.js'

const debug = Debug('qdone:queueManager')

export class QueueManager {
  constructor (opt, queues, resolveSeconds = 10) {
    this.opt = opt
    this.queues = queues
    this.resolveSeconds = resolveSeconds
    this.selectedPairs = []
    this.icehouse = {}
    this.refresh = 0
    this.publishedRefresh = 0
    this.pendingHints = new Set()
    this.wakeIds = new Map()
    this.resolveTimeout = undefined
    this.shutdownRequested = false
    this.resolvePromise = this.resolveQueues()
  }

  // Sends a queue to the icehouse, where it waits for a while before being
  // checked again
  /** @param {string} qrl @param {boolean} emptyReceive @param {boolean} receiveError @returns {void} */
  updateIcehouse (qrl, emptyReceive, receiveError = false) {
    const foundEntry = !!this.icehouse[qrl]
    const { lastCheck, secondsToWait, numEmptyReceives } = this.icehouse[qrl] || {
      lastCheck: new Date(),
      secondsToWait: Math.round(20 + 10 * Math.random()),
      numEmptyReceives: 0 + emptyReceive
    }
    if (emptyReceive) {
      const now = new Date()
      const secondsElapsed = lastCheck - now
      const minWait = 10
      const maxWait = 120
      const baseSeconds = numEmptyReceives ** 2 * 20
      const jitterSeconds = Math.round((Math.random() - 0.5) * baseSeconds)
      const newSecondsToWait = Math.max(minWait, Math.min(maxWait, baseSeconds + jitterSeconds))
      // Successful empty polls may retry sooner; errors retain the original backoff.
      const waitSeconds = !receiveError && this.opt.emptyReceiveBackoffSeconds !== undefined
        ? Math.min(newSecondsToWait, this.opt.emptyReceiveBackoffSeconds)
        : newSecondsToWait
      const newEntry = { receiveError, lastCheck: now, secondsToWait: waitSeconds, numEmptyReceives: numEmptyReceives + 1 }
      this.icehouse[qrl] = newEntry
      if (this.opt.verbose) {
        console.error(chalk.blue('Sending queue to icehouse'), qrl, chalk.blue('for'), waitSeconds, chalk.blue('seconds'))
      }
      debug({ foundEntry, newEntry, lastCheck, secondsToWait, now, secondsElapsed, maxWait, minWait, baseSeconds, jitterSeconds })
    } else {
      delete this.icehouse[qrl]
    }
  }

  // Returns true if the queue should be kept in the icehouse
  keepInIcehouse (qrl, now) {
    if (this.icehouse[qrl]) {
      const { lastCheck, secondsToWait } = this.icehouse[qrl]
      const secondsElapsed = Math.round((now - lastCheck) / 1000)
      debug({ icehouseCheck: { qrl, lastCheck, secondsToWait, secondsElapsed } })
      const letOut = secondsElapsed > secondsToWait
      if (letOut) {
        delete this.icehouse[qrl]
        if (this.opt.verbose) {
          console.error(chalk.blue('Coming out of icehouse:'), qrl)
        }
      }
      return !letOut
    } else {
      return false
    }
  }

  // Bound optional lookups to a fraction of one 300ms receive tick. A stalled
  // cache client must not accumulate another request on every discovery pass.
  async checkActivity (qname, qrl) {
    if (!this.icehouse[qrl]) return cheapIdleCheck(qname, qrl, this.opt)
    const miss = { result: { idle: true } }
    if (this.pendingHints.has(qrl)) return miss
    this.pendingHints.add(qrl)
    const lookup = cheapIdleCheck(qname, qrl, this.opt, true)
      .finally(() => this.pendingHints.delete(qrl))
    let timer
    const deadline = new Promise(resolve => { timer = setTimeout(() => resolve(miss), 100) })
    try {
      return await Promise.race([lookup, deadline])
    } finally {
      clearTimeout(timer)
    }
  }

  async resolveQueues () {
    clearTimeout(this.resolveTimeout)
    if (this.shutdownRequested) return
    const refresh = ++this.refresh
    this.resolveTimeout = setTimeout(() => {
      this.resolvePromise = this.resolveQueues()
    }, this.resolveSeconds * 1000)
    if (this.opt.verbose) {
      console.error(chalk.blue('Will resolve queues again in ' + this.resolveSeconds + ' seconds'))
    }

    // Start processing
    const qnames = this.queues.map(queue => normalizeQueueName(queue, this.opt))
    const pairs = await getQnameUrlPairs(qnames, this.opt)
    if (this.opt.verbose) console.error(chalk.blue('Resolving queues:'), pairs.map(({ qname }) => qname))

    if (this.shutdownRequested) return

    // Filter out queues
    const now = new Date()
    const filteredPairs = pairs
      // first failed
      .filter(({ qname, qrl }) => {
        // A wildcard can discover FIFO queues even when FIFO-only mode is off.
        const { failSuffix, fifo } = this.opt
        const isFailQueue = qname.endsWith(failSuffix + '.fifo') || (!fifo && qname.endsWith(failSuffix))
        return this.opt.includeFailed ? true : !isFailQueue
      })
      // next fifo
      .filter(({ qname, qrl }) => {
        const isFifo = qname.endsWith('.fifo')
        return this.opt.fifo ? isFifo : true
      })
      // next dead
      .filter(({ qname, qrl }) => {
        const isFifo = qname.endsWith('.fifo')
        const isDead = isFifo ? qname.endsWith('_dead.fifo') : qname.endsWith('_dead')
        return this.opt.includeDead ? true : !isDead
      })
      // then icehouse
      .filter(({ qname, qrl }) => !this.keepInIcehouse(qrl, now) ||
        (this.opt.activeOnly && this.opt.cacheUri && !this.icehouse[qrl].receiveError))
    const wakeIds = new Map()
    // Figure out which pairs are active
    const activePairs = []
    if (this.opt.activeOnly) {
      if (this.opt.verbose) {
        console.error(chalk.blue('  checking active only'))
      }
      await Promise.all(filteredPairs.map(async ({ qname, qrl }) => {
        const { result: { idle, wakeId } } = await this.checkActivity(qname, qrl)
        if (wakeId) wakeIds.set(qrl, wakeId)
        debug({ idle, qname })
        if (!idle) activePairs.push({ qname, qrl })
      }))
    }

    // Let a newer pass make progress while a slow one is waiting for SQS.
    if (this.shutdownRequested || refresh < this.publishedRefresh) return
    this.publishedRefresh = refresh

    // Figure out which queues we want to listen on, choosing between active and
    // all, filtering out failed queues if the user wants that
    for (const [qrl, wakeId] of wakeIds) {
      if (wakeId !== this.wakeIds.get(qrl) && !this.icehouse[qrl]?.receiveError) delete this.icehouse[qrl]
    }
    // A timed-out optional lookup must not turn the same hint into a new one.
    for (const { qrl } of pairs) {
      if (!wakeIds.has(qrl) && this.icehouse[qrl] && this.wakeIds.has(qrl)) wakeIds.set(qrl, this.wakeIds.get(qrl))
    }
    this.wakeIds = wakeIds
    this.selectedPairs = this.opt.activeOnly
      ? activePairs.filter(({ qrl }) => !this.icehouse[qrl])
      : filteredPairs

    // Randomize order
    this.selectedPairs.sort(() => 0.5 - Math.random())
    if (this.opt.verbose) console.error(chalk.blue('  selected:\n  ') + this.selectedPairs.map(({ qname }) => qname).join('\n  '))
    debug('selectedPairs', this.selectedPairs)

    // Finished resolving
    if (this.opt.verbose) {
      console.error(chalk.blue('Done resolving'))
      console.error()
    }
  }

  // Return the next queue in the lineup
  nextPair () {
    const pair = this.selectedPairs.shift()
    this.selectedPairs.push(pair)
    return pair
  }

  getPairs () {
    const now = new Date()
    this.selectedPairs.sort(() => 0.5 - Math.random())
    return this.selectedPairs.filter(({ qname, qrl }) => !this.keepInIcehouse(qrl, now))
  }

  async shutdown () {
    this.shutdownRequested = true
    clearTimeout(this.resolveTimeout)
    if (this.opt.verbose) {
      console.error(chalk.blue('Waiting for queues to resolve'))
    }
    await this.resolvePromise
  }
}
