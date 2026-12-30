import { constants, closeSync, fstatSync, openSync, readSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { performance } from 'node:perf_hooks'

// Read one small, atomically replaced record from a trusted local directory.
// Never write the file, including during shutdown or a supervisor handoff.
function readGrant (path) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const stat = fstatSync(fd)
    if (!stat.isFile() || stat.size < 1 || stat.size > 1024) return
    const data = Buffer.alloc(stat.size)
    if (readSync(fd, data, 0, data.length, 0) !== data.length) return
    return JSON.parse(data.toString())
  } finally {
    closeSync(fd)
  }
}

export function filePermit (path) {
  if (typeof path !== 'string' || !path) throw new Error('receive-permit-file requires a path')
  const workerId = randomUUID()
  console.error(JSON.stringify({ event: 'RECEIVE_PERMIT_REQUIRED', workerId }))
  let sequence = -1
  let expiresAt = 0
  let deadline = 0
  let superseded = false
  return () => {
    if (superseded) return false
    try {
      const record = readGrant(path)
      if (record?.workerId !== workerId) {
        if (sequence >= 0 && typeof record?.workerId === 'string' && record.workerId &&
          Number.isSafeInteger(record.sequence) && record.sequence >= 0 &&
          Number.isSafeInteger(record.expiresAt) && typeof record.accepting === 'boolean') superseded = true
        return false
      }
      if (!Number.isSafeInteger(record.sequence) || record.sequence < 0 || record.sequence < sequence) return false
      if (record.sequence > sequence) {
        sequence = record.sequence
        expiresAt = Number.isSafeInteger(record.expiresAt) ? record.expiresAt : 0
        deadline = performance.now() + (expiresAt - Date.now())
      }
      // Revocation or expiry consumes this sequence even if the wall clock rolls back.
      if (record.accepting !== true || record.expiresAt !== expiresAt ||
        Date.now() >= expiresAt || performance.now() >= deadline) {
        deadline = 0
        return false
      }
      return true
    } catch {
      return false
    }
  }
}
