import PSHRef from './PSHRef'
import PSHCollection from './PSHCollection'
import type PSHDatabase from './PSHDatabase'
import PSHDeferredWrite from './PSHDeferredWrite'
import { PSHSQLTransactionHandle } from './PSHSQLDriver'
import Pea from './Pea'
import { maybeLog } from './shared'


export default class PSHTransaction {
  private readonly db: PSHDatabase
  private pending: PSHCommand[] = []
  // Collections referenced by pending commands whose table creation hasn't been
  // waited on yet. execute() previously ran the batched INSERTs without
  // awaiting any of this, so a transaction touching a collection for the
  // first time raced its own table creation -- sometimes a clean "no such
  // table" error, sometimes (confirmed empirically) the INSERT silently
  // losing to a CREATE TABLE that hadn't landed yet, with no error at all.
  private pendingCollections = new Set<PSHCollection>()

  constructor(db: PSHDatabase) {
    this.db = db
  }

  get count() {
    return this.pending.length
  }

  add<T extends Pea>(col: PSHCollection, doc: T) {
    this.pendingCollections.add(col)
    this.pending.push(new PSHAdd(col, doc))
  }

  /**
   * Queues a delete by id. It commits with everything else in the batch, or not
   * at all, in the order the calls were made. An id that isn't there is fine.
   */
  remove(col: PSHCollection, id: string) {
    this.pendingCollections.add(col)
    this.pending.push({ toWrite: () => this.db.toDelete(col.name, id) })
  }

  async executeBatch<T>(items: Iterable<T>, callback: (x: T) => void, batchSize: number) {
    let count = 0
    for (const item of items) {
      callback(item)
      if (this.pending.length >= batchSize) {
        count += this.pending.length
        await this.execute()
      }
    }
    if (this.pending.length > 0) {
      count += this.pending.length
      await this.execute()
    }
    return count
  }

  async executeAsyncBatch<T>(items: AsyncGenerator<T>, callback: (x: T) => Promise<void>, batchSize: number) {
    let count = 0
    for await (const item of items) {
      await callback(item)
      if (this.pending.length >= batchSize) {
        count += this.pending.length
        await this.execute()
      }
    }
    if (this.pending.length > 0) {
      count += this.pending.length
      await this.execute()
    }
    return count
  }

  /**
   * Runs everything queued in one transaction. If it fails, nothing is stored
   * and everything stays queued. Live queries aren't notified: a batch emits no
   * events.
   */
  async execute() {
    maybeLog('PSHTransaction.execute...')
    await Promise.all([...this.pendingCollections].map(col => col.initialize()))
    this.pendingCollections.clear()
    const writeAll = (tx: PSHSQLTransactionHandle) => this.pending.map(c => c.toWrite()).forEach(({ sql, args }) => tx.executeSql(sql, args))
    await this.db.sqlDb.transaction(writeAll).then(() => this.pending = [])
  }
}

interface PSHCommand {
  toWrite: () => PSHDeferredWrite
}

class PSHAdd implements PSHCommand {
  ref: PSHRef
  obj: Pea

  constructor(col: PSHCollection, obj: Pea) {
    // col.ref() with no argument mints a brand-new random id -- passing
    // obj.id keeps this write targeting the document the caller actually
    // gave us. Without this, every PSHTransaction.add() silently discarded
    // the caller's id and wrote a new row under a fresh random uuid instead,
    // making the batch API unusable for updating (as opposed to only ever
    // inserting brand-new) documents.
    this.ref = col.ref(obj.id)
    this.obj = obj
  }

  toWrite() {
    const { collection, id } = this.ref
    return collection.db.toWrite(collection.name, id, this.obj)
  }
}