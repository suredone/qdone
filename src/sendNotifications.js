import { channel } from 'node:diagnostics_channel'

const accepted = channel('qdone:accepted')
const delayed = channel('qdone:delayed')

function confirmed (row) {
  const id = row?.MessageId
  return typeof id === 'string' && id !== 'duplicate' && /^\S+$/.test(id) &&
    row.Code === undefined && row.SenderFault === undefined
}

// Use request IDs, not response order or broker message IDs. Even a partial
// failure can include a confirmed subset before the caller sees a rejection.
function acceptedEntries (entries, result) {
  const successes = result?.Successful
  const failures = result?.Failed
  if (!Array.isArray(successes) || (failures !== undefined && !Array.isArray(failures))) return []
  return entries.filter(({ Id }) => {
    if (typeof Id !== 'string' || !Id.trim() || entries.filter(entry => entry.Id === Id).length !== 1) return false
    const matches = successes.filter(row => row?.Id === Id)
    return matches.length === 1 && confirmed(matches[0]) && !failures?.some(row => row?.Id === Id)
  })
}

export function notifySend (request, result) {
  if (!accepted.hasSubscribers && !delayed.hasSubscribers) return
  let queueUrl
  let immediate = false
  const delays = []
  try {
    queueUrl = request.QueueUrl
    if (typeof queueUrl !== 'string' || !queueUrl.trim()) return
    const status = result?.$metadata?.httpStatusCode
    if (status !== undefined && status !== 200) return
    const entries = request.Entries
      ? acceptedEntries(request.Entries, result)
      : confirmed(result) ? [request] : []
    for (const { DelaySeconds: delay = 0 } of entries) {
      if (delay === 0 || delay === '0') immediate = true
      else if ((typeof delay === 'number' || (typeof delay === 'string' && /^\d+$/.test(delay))) &&
        Number.isInteger(+delay) && +delay > 0 && +delay <= 900) delays.push(+delay)
    }
  } catch {
    // Observing a malformed response cannot turn a sent message into a retry.
    return
  }
  if (immediate) accepted.publish(queueUrl)
  if (delays.length) delayed.publish({ queueUrl, delays })
}
