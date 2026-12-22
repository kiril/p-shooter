import PSHDatabase from '../PSHDatabase'
import PSHOutbox from './PSHOutbox'
import { PSHSyncTransport } from './PSHSyncTypes'
import { maybeLog, maybeWarn } from '../shared'

export interface PSHSyncResult {
  pushed: number
  applied: number
  skipped: number
  /** Changes still queued after this run -- non-zero means push stopped early. */
  remaining: number
}

const DEFAULT_BATCH_SIZE = 100

/**
 * Drives sync: drains the outbox through the transport, then applies what the
 * transport returns.
 *
 * Explicitly driven -- `sync()` returns a promise and does nothing on its own.
 * No internal timer, no background thread. When sync runs is an application
 * decision (on foreground, on a user action, on connectivity change), and a
 * storage library starting its own network activity on a schedule the app
 * can't see is a bad citizen on a mobile device.
 */
export default class PSHSyncEngine {
  private readonly db: PSHDatabase
  private readonly transport: PSHSyncTransport
  private readonly outbox: PSHOutbox
  private readonly batchSize: number
  private running: Promise<PSHSyncResult> | null = null

  constructor(db: PSHDatabase, transport: PSHSyncTransport) {
    if (!db.outbox) {
      throw new Error('PSHSyncEngine: database was not opened with config.sync -- there is no outbox to drain')
    }
    this.db = db
    this.transport = transport
    this.outbox = db.outbox
    this.batchSize = db.syncConfig?.batchSize ?? DEFAULT_BATCH_SIZE
  }

  /** Queued local changes not yet accepted by the remote. */
  async pendingCount(): Promise<number> {
    return this.outbox.count()
  }

  /**
   * Push, then pull.
   *
   * Push first so a local change and the remote's view of it don't cross: if
   * we pulled first, a remote version of a document we've just edited would be
   * resolved against local state that the remote hasn't seen yet, and a
   * perfectly good local write could lose to a version that predates it.
   *
   * Concurrent calls share one run rather than queueing a second -- two
   * overlapping drains would hand the same outbox rows to the transport twice.
   */
  async sync(): Promise<PSHSyncResult> {
    if (this.running) {
      maybeLog('PSHSyncEngine.sync: already running, joining in-flight run')
      return this.running
    }
    this.running = this.run()
    try {
      return await this.running
    } finally {
      this.running = null
    }
  }

  private async run(): Promise<PSHSyncResult> {
    const pushed = await this.push()
    const { applied, skipped } = await this.pull()
    return { pushed, applied, skipped, remaining: await this.outbox.count() }
  }

  /**
   * Drains the outbox in oldest-first batches until it's empty.
   *
   * Rows are deleted only after push() resolves, so an interrupted run leaves
   * them queued and they go out next time. The remote must therefore treat
   * (collection, id, hlc) as idempotent -- re-delivery is the designed failure
   * mode, because the alternative is losing writes.
   */
  async push(): Promise<number> {
    let pushed = 0
    for (;;) {
      const batch = await this.outbox.pending(this.batchSize)
      if (!batch.length) return pushed

      // Strip the local bookkeeping columns -- seq and attempts are ours, not
      // the remote's business.
      const changes = batch.map(({ collection, id, op, hlc, json }) => ({ collection, id, op, hlc, json }))
      try {
        await this.transport.push(changes)
      } catch (e) {
        // Count the failure and stop. Leaving the batch queued is the whole
        // point of an outbox; retrying here in a tight loop would just hammer
        // a remote that is probably down.
        maybeWarn('PSHSyncEngine.push: transport failed, leaving batch queued', e)
        await this.outbox.recordFailure(batch.map(b => b.seq))
        throw e
      }
      await this.outbox.ack(batch.map(b => b.seq))
      pushed += batch.length

      // A short final batch means the queue is drained.
      if (batch.length < this.batchSize) return pushed
    }
  }

  /**
   * Fetches remote changes page by page and applies each against local state,
   * until the remote has nothing more (see PSHSyncTransport.pull).
   *
   * The cursor advances only after every change in a page has been applied,
   * so an interruption re-fetches the page rather than skipping it. That makes
   * pull at-least-once, which is safe here because applying a change is
   * idempotent: resolution compares versions, so re-applying the same change
   * is a no-op the second time.
   */
  async pull(): Promise<{ applied: number, skipped: number }> {
    let applied = 0
    let skipped = 0
    let cursor = await this.outbox.getCursor()
    for (;;) {
      const { changes, cursor: next, hasMore } = await this.transport.pull(cursor)

      for (const change of changes) {
        if (await this.db.applyRemote(change)) {
          applied++
        } else {
          skipped++
        }
      }

      const advanced = Boolean(next) && next !== cursor
      if (advanced) {
        await this.outbox.setCursor(next)
        cursor = next
      }
      maybeLog('PSHSyncEngine.pull', { received: changes.length, applied, skipped, cursor, hasMore })

      if (hasMore && !advanced) {
        // Asking again would fetch this same page forever, and stopping quietly
        // would report a partial pull as a complete one.
        throw new Error('PSHSyncEngine.pull: transport reported hasMore without advancing the cursor')
      }
      if (!(hasMore ?? (advanced && changes.length > 0))) {
        return { applied, skipped }
      }
    }
  }
}
