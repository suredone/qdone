/* eslint-env jest */

import { jest } from '@jest/globals'

let loadavg
jest.unstable_mockModule('fs', () => {
  const fs = {
    readFileSync: jest.fn(path => {
      if (path !== '/proc/loadavg') throw new Error('Unexpected read: ' + path)
      if (loadavg instanceof Error) throw loadavg
      return loadavg
    })
  }
  return { ...fs, default: fs }
})

const { SystemMonitor, parseRunQueue } = await import('../src/scheduler/systemMonitor.js')

describe('run queue read', () => {
  it.each([
    ['0.52 0.58 0.59 1/1127 4567\n', 0],
    ['107.69 27.16 9.11 461/1127 3301\n', 460],
    ['0.00 0.00 0.00 0/12 1', 0],
    ['1.00 1.00 1.00 49/300 77', 48]
  ])('reads the runnable tasks other than the reader from %j', (text, expected) => {
    expect(parseRunQueue(text)).toBe(expected)
  })

  it.each([
    [''],
    ['0.52 0.58 0.59'],
    ['0.52 0.58 0.59 x/1127 4567'],
    ['0.52 0.58 0.59 -1/1127 4567'],
    ['0.52 0.58 0.59 12 4567'],
    ['0.52 0.58 0.59 12/x 4567'],
    ['0.52 0.58 0.59 12/ 4567']
  ])('treats %j as unknown', text => {
    expect(parseRunQueue(text)).toBeUndefined()
  })

  it('reads /proc/loadavg on each call and gives undefined where it is missing', () => {
    const monitor = Object.create(SystemMonitor.prototype)
    loadavg = '3.10 2.00 1.00 20/400 9\n'
    expect(monitor.getRunQueue()).toBe(19)
    loadavg = '3.10 2.00 1.00 5/400 9\n'
    expect(monitor.getRunQueue()).toBe(4)
    loadavg = Object.assign(new Error('ENOENT: no such file or directory'), { code: 'ENOENT' })
    expect(monitor.getRunQueue()).toBeUndefined()
  })
})
