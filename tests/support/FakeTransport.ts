import { PSHChange, PSHSyncTransport } from '../../src/sync/PSHSyncTypes'

/**
 * In-memory transport. The point of the consumer-owned-transport design is
 * that sync becomes fully testable without a network -- all the interesting
 * behaviour (ordering, tombstones, conflicts, retry) is local.
 */
export default class FakeTransport implements PSHSyncTransport {
  /** Everything push() has been handed, in order, flattened. */
  received: PSHChange[] = []
  /** Batch sizes as they arrived, for asserting batching behaviour. */
  batches: number[] = []
  /** Changes pull() will hand back, keyed by the cursor they follow. */
  private queued: PSHChange[][] = []
  cursors: Array<string | null> = []
  failPushWith: Error | null = null
  failPullWith: Error | null = null
  private cursorSeq = 0

  queue(changes: PSHChange[]) {
    this.queued.push(changes)
  }

  async push(changes: PSHChange[]): Promise<void> {
    if (this.failPushWith) throw this.failPushWith
    this.batches.push(changes.length)
    this.received.push(...changes)
  }

  async pull(cursor: string | null): Promise<{ changes: PSHChange[], cursor: string }> {
    if (this.failPullWith) throw this.failPullWith
    this.cursors.push(cursor)
    const changes = this.queued.shift() || []
    return { changes, cursor: `cursor-${++this.cursorSeq}` }
  }
}
