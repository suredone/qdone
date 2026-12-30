// Local decisions must be synchronous. An unavailable policy skips this poll.
function decide (check, ...args) {
  try {
    const value = check(...args)
    if (typeof value === 'boolean') return value
    if (value?.then) Promise.resolve(value).catch(() => {})
  } catch {}
}

export class ReceivePolicy {
  constructor (opt, options) {
    this.single = options.singleMessageReceiveQueues
    this.fast = options.isSingleMessageFastPollQueue
    this.drainAll = options.pendingReceiveDrain === undefined && opt.drainPendingReceives
    this.deadline = 0
    this.cancelled = 0

    if (this.single !== undefined && !(this.single instanceof Set)) throw new Error('singleMessageReceiveQueues must be a Set.')
    if (this.fast !== undefined && typeof this.fast !== 'function') throw new Error('isSingleMessageFastPollQueue must be a function.')
    this.fastOptions = { ...opt, waitTime: options.waitTime === 0 ? 0 : Math.min(5, opt.waitTime) }

    if (options.pendingReceiveDrain !== undefined) {
      if (opt.receivePermit) throw new Error('pendingReceiveDrain cannot override receivePermit.')
      const { queues, timeoutMs, allowed } = options.pendingReceiveDrain || {}
      if (!(queues instanceof Set) || typeof allowed !== 'function' ||
          !Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2147483647) {
        throw new Error('pendingReceiveDrain requires a Set of queues, an allowed function and a positive timer-safe timeoutMs.')
      }
      this.drain = { queues, timeoutMs, allowed }
    }
  }

  select (opt, qname) {
    const fast = this.fast ? decide(this.fast, qname) : false
    if (fast === undefined) return
    if (fast) return { limit: 1, options: this.fastOptions }
    return { limit: this.single?.has(qname) ? 1 : opt.batchLimit, options: opt }
  }

  canDrain (qname) {
    if (!this.drain) return this.drainAll
    return this.drain.queues.has(qname) && performance.now() < this.deadline &&
      decide(this.drain.allowed) === true && performance.now() < this.deadline
  }

  stop (polls, start) {
    if (this.drainAll || !polls.size) return
    let timer
    const cancel = controller => {
      if (controller.signal.aborted) return
      this.cancelled++
      controller.abort()
    }
    if (this.drain) {
      this.deadline = start + this.drain.timeoutMs
      timer = setTimeout(() => {
        for (const controller of polls.keys()) cancel(controller)
      }, Math.max(0, this.deadline - performance.now()))
    }
    for (const [controller, qname] of polls) {
      if (!this.canDrain(qname)) cancel(controller)
    }
    return timer
  }

  wait (response, signal) {
    if (!this.drain) return response
    // A transport may still be waiting on a socket when the local budget expires.
    const cancelled = new Promise(resolve => {
      if (signal.aborted) resolve([])
      else signal.addEventListener('abort', () => resolve([]), { once: true })
    })
    return Promise.race([response, cancelled])
  }
}
