import PSHHybridClock from '../src/sync/PSHHybridClock'

/** Controllable physical clock, so skew and stalls are deterministic. */
const fakeClock = (start = 1_000_000) => {
  let t = start
  return { read: () => t, set: (v: number) => { t = v }, advance: (by: number) => { t += by } }
}

describe('PSHHybridClock.now', () => {
  it('is strictly increasing even when physical time does not advance', () => {
    const clock = fakeClock()
    const hlc = new PSHHybridClock('deviceA', clock.read)
    const stamps = [hlc.now(), hlc.now(), hlc.now()]
    expect(stamps).toEqual([...stamps].sort())
    expect(new Set(stamps).size).toBe(3)
  })

  it('resets the counter once physical time moves on', () => {
    const clock = fakeClock()
    const hlc = new PSHHybridClock('deviceA', clock.read)
    hlc.now(); hlc.now()
    expect(PSHHybridClock.parse(hlc.now()).counter).toBe(2)
    clock.advance(5)
    const next = PSHHybridClock.parse(hlc.now())
    expect(next.counter).toBe(0)
    expect(next.wall).toBe(1_000_005)
  })

  it('stays monotonic when the system clock jumps backwards', () => {
    // An NTP correction stepping the clock back must not let a node re-issue
    // timestamps that sort before ones it already handed out.
    const clock = fakeClock()
    const hlc = new PSHHybridClock('deviceA', clock.read)
    const before = hlc.now()
    clock.set(500_000) // clock goes backwards half a second
    const after = hlc.now()
    expect(PSHHybridClock.compare(after, before)).toBeGreaterThan(0)
  })
})

describe('PSHHybridClock.receive', () => {
  it('advances past a remote timestamp from a clock that is ahead', () => {
    // The wall-clock-LWW failure this exists to prevent: a fast remote device
    // would otherwise win every subsequent conflict.
    const clock = fakeClock()
    const local = new PSHHybridClock('local', clock.read)
    const fast = new PSHHybridClock('fast', () => clock.read() + 30_000)

    const remote = fast.now()
    expect(PSHHybridClock.compare(remote, local.now())).toBeGreaterThan(0) // remote ahead

    local.receive(remote)
    expect(PSHHybridClock.compare(local.now(), remote)).toBeGreaterThan(0) // now we're past it
  })

  it('carries the counter when remote shares our wall time', () => {
    const clock = fakeClock()
    const a = new PSHHybridClock('nodeA', clock.read)
    const b = new PSHHybridClock('nodeB', clock.read)
    const fromB = b.now()
    a.receive(fromB)
    expect(PSHHybridClock.compare(a.now(), fromB)).toBeGreaterThan(0)
  })

  it('does not move backwards on a stale remote timestamp', () => {
    const clock = fakeClock()
    const hlc = new PSHHybridClock('local', clock.read)
    clock.advance(10_000)
    const current = hlc.now()
    hlc.receive('000000000000000001-00000-ancient')
    expect(PSHHybridClock.compare(hlc.now(), current)).toBeGreaterThan(0)
  })

  it('converges two nodes exchanging writes', () => {
    const clock = fakeClock()
    const a = new PSHHybridClock('nodeA', clock.read)
    const b = new PSHHybridClock('nodeB', () => clock.read() - 7_000) // b's clock is behind
    const order: string[] = []
    for (let i = 0; i < 5; i++) {
      const fromA = a.now(); order.push(fromA); b.receive(fromA)
      const fromB = b.now(); order.push(fromB); a.receive(fromB)
      clock.advance(1)
    }
    // Every timestamp sorts in the order it was actually created, despite the
    // 7-second skew between the two clocks.
    expect(order).toEqual([...order].sort())
  })
})

describe('PSHHybridClock encoding', () => {
  it('sorts lexicographically in the same order as numerically', () => {
    const clock = fakeClock(1)
    const hlc = new PSHHybridClock('n', clock.read)
    const stamps: string[] = []
    for (const t of [1, 9, 10, 99, 100, 1000, 999_999_999_999]) {
      clock.set(t)
      stamps.push(hlc.now())
    }
    // Naive unpadded encoding would put "9" after "10" here.
    expect(stamps).toEqual([...stamps].sort())
  })

  it('round-trips through parse', () => {
    const clock = fakeClock(1_700_000_000_000)
    const hlc = new PSHHybridClock('deviceA', clock.read)
    hlc.now()
    const parsed = PSHHybridClock.parse(hlc.now())
    expect(parsed).toEqual({ wall: 1_700_000_000_000, counter: 1, nodeId: 'deviceA' })
  })

  it('rejects a malformed timestamp instead of returning NaN', () => {
    expect(() => PSHHybridClock.parse('not-a-timestamp')).toThrow(/malformed timestamp/)
    expect(() => PSHHybridClock.parse('')).toThrow(/malformed timestamp/)
  })

  it('rejects a nodeId that would make the encoding ambiguous', () => {
    expect(() => new PSHHybridClock('has-dash')).toThrow(/no "-"/)
    expect(() => new PSHHybridClock('')).toThrow(/non-empty/)
  })

  it('breaks ties between nodes by nodeId, giving a total order', () => {
    const clock = fakeClock()
    const a = new PSHHybridClock('aaa', clock.read).now()
    const b = new PSHHybridClock('bbb', clock.read).now()
    expect(PSHHybridClock.compare(a, b)).toBeLessThan(0)
    expect(PSHHybridClock.compare(a, a)).toBe(0)
  })
})

describe('PSHHybridClock.isNewer', () => {
  it('treats an absent timestamp as oldest', () => {
    const hlc = new PSHHybridClock('n', fakeClock().read)
    const stamp = hlc.now()
    expect(PSHHybridClock.isNewer(stamp, null)).toBe(true)
    expect(PSHHybridClock.isNewer(stamp, undefined)).toBe(true)
    expect(PSHHybridClock.isNewer(stamp, stamp)).toBe(false) // equal is not newer
  })
})

describe('PSHHybridClock state', () => {
  it('survives a restart without re-issuing a used timestamp', () => {
    const clock = fakeClock()
    const before = new PSHHybridClock('deviceA', clock.read)
    const last = before.now()

    // Process restarts; physical clock has not advanced.
    const after = new PSHHybridClock('deviceA', clock.read)
    after.restore(before.state)
    expect(PSHHybridClock.compare(after.now(), last)).toBeGreaterThan(0)
  })

  it('would regress without restore -- pinning why state persistence matters', () => {
    const clock = fakeClock()
    const before = new PSHHybridClock('deviceA', clock.read)
    before.now()
    const last = before.now()
    const fresh = new PSHHybridClock('deviceA', clock.read)
    expect(PSHHybridClock.compare(fresh.now(), last)).toBeLessThan(0)
  })
})
