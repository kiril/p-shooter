/**
 * Hybrid logical clock.
 *
 * Sync needs to answer "which of these two versions is newer?" across devices
 * whose clocks disagree. Wall-clock last-write-wins answers it badly: a device
 * 30 seconds fast wins every conflict until it drifts back, silently
 * discarding writes made after its own. The failure is invisible -- no error,
 * just data that quietly loses.
 *
 * An HLC keeps wall-clock time as its coarse component so ordering still means
 * roughly "when", but adds a logical counter that advances whenever physical
 * time doesn't, and pulls itself forward on hearing a remote timestamp. That
 * makes it monotonic per node and causally consistent across nodes, while
 * still degrading to plain timestamp ordering when clocks happen to agree.
 *
 * Encoded as a fixed-width sortable string, `wall-counter-nodeId`:
 *
 *     000001756400000000-00000-deviceA
 *
 * Fixed width matters: it means lexicographic string comparison is the same as
 * component-wise numeric comparison, so timestamps can be ORDER BY'd in SQL
 * and compared with `<` in JS without parsing either side.
 */

const WALL_DIGITS = 18
const COUNTER_DIGITS = 5

export interface PSHHybridClockState {
  wall: number
  counter: number
}

export default class PSHHybridClock {
  readonly nodeId: string
  private wall = 0
  private counter = 0
  private readonly physical: () => number

  /**
   * `physical` is injectable so tests can drive skew and stalled clocks
   * deterministically. It defaults to Date.now.
   */
  constructor(nodeId: string, physical: () => number = Date.now) {
    if (!nodeId || /[-]/.test(nodeId)) {
      // `-` is the field separator in the encoding, so a nodeId containing one
      // would make timestamps ambiguous to parse.
      throw new Error(`PSHHybridClock: nodeId must be non-empty and contain no "-" (got ${JSON.stringify(nodeId)})`)
    }
    this.nodeId = nodeId
    this.physical = physical
  }

  /** Mints a timestamp strictly greater than every timestamp this clock has issued or seen. */
  now(): string {
    const physical = this.physical()
    if (physical > this.wall) {
      this.wall = physical
      this.counter = 0
    } else {
      // Physical time didn't advance (same millisecond, or the system clock
      // went backwards). The logical counter carries the ordering instead, so
      // two writes in the same millisecond -- or during an NTP step backwards
      // -- still get distinct, increasing timestamps.
      this.counter++
    }
    return encode(this.wall, this.counter, this.nodeId)
  }

  /**
   * Observes a timestamp from another node, advancing this clock past it.
   *
   * This is what makes the ordering causal rather than merely wall-clock: once
   * we've seen a remote write, anything we mint afterwards sorts after it,
   * whatever our local clock reads.
   */
  receive(remote: string): void {
    const parsed = PSHHybridClock.parse(remote)
    const physical = this.physical()
    const wall = Math.max(this.wall, parsed.wall, physical)

    if (wall === this.wall && wall === parsed.wall) {
      this.counter = Math.max(this.counter, parsed.counter) + 1
    } else if (wall === this.wall) {
      this.counter++
    } else if (wall === parsed.wall) {
      this.counter = parsed.counter + 1
    } else {
      // Physical time overtook both -- no logical carry needed.
      this.counter = 0
    }
    this.wall = wall
  }

  /** Current state, for persisting a clock across process restarts. */
  get state(): PSHHybridClockState {
    return { wall: this.wall, counter: this.counter }
  }

  /** Restores persisted state. Without this, a restart could re-issue timestamps it already used. */
  restore({ wall, counter }: PSHHybridClockState): void {
    this.wall = wall
    this.counter = counter
  }

  static parse(timestamp: string): { wall: number, counter: number, nodeId: string } {
    const match = /^(\d+)-(\d+)-(.+)$/.exec(timestamp)
    if (!match) {
      throw new Error(`PSHHybridClock: malformed timestamp ${JSON.stringify(timestamp)}`)
    }
    return { wall: Number(match[1]), counter: Number(match[2]), nodeId: match[3] }
  }

  /**
   * Orders two timestamps: negative if `a` is older, positive if newer, 0 if
   * identical. Plain string comparison, which the fixed-width encoding makes
   * correct -- the nodeId breaks ties so the result is a total order and never
   * 0 for distinct nodes writing in the same logical instant.
   */
  static compare(a: string, b: string): number {
    return a < b ? -1 : a > b ? 1 : 0
  }

  /** True when `a` is strictly newer than `b`. Null/undefined counts as oldest. */
  static isNewer(a: string, b: string | null | undefined): boolean {
    if (!b) return true
    return PSHHybridClock.compare(a, b) > 0
  }
}

const encode = (wall: number, counter: number, nodeId: string): string =>
  `${String(wall).padStart(WALL_DIGITS, '0')}-${String(counter).padStart(COUNTER_DIGITS, '0')}-${nodeId}`
