import { ReceiveMessageCommand } from '@aws-sdk/client-sqs'

export class IntakeClosed extends Error {}

/** Require an explicit, synchronous grant. Never wait on a remote policy here. */
export function mayReceive (opt, stopping) {
  if (stopping()) return false
  if (opt.receivePermit === undefined) return true
  try {
    const decision = opt.receivePermit()
    if (decision === true) return !stopping()
    if (decision?.then) Promise.resolve(decision).catch(() => {})
  } catch {
    // Missing evidence leaves intake closed.
  }
  return false
}

export function receiveCommand (input, opt, stopping) {
  const command = new ReceiveMessageCommand(input)
  // Signing and retries can outlive the decision that reserved this poll.
  command.middlewareStack.add(next => async args => {
    if (!mayReceive(opt, stopping)) throw new IntakeClosed('Receive intake closed')
    return next(args)
  }, { name: 'checkReceiveIntake', step: 'deserialize', priority: 'low' })
  return command
}
