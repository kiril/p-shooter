export { default as PSHDatabase } from './PSHDatabase'
export { default as PSHCollection } from './PSHCollection'
export type { default as Pea } from './Pea'
export type { PSHIndexSpec } from './PSHIndexing'
export { default as PSHIndexing } from './PSHIndexing'
export { PSHEventType, default as PSHEvent, PSHWrite, PSHDelete, PSHEventBatch } from './events/PSHEvent'
export { default as useFresh } from './hooks/useFresh'
export type { default as PSHDatabaseQuery, PSHDatabaseQueryCondition, PSHDatabaseQueryOperand, PSHDatabaseQueryOperator, PSHDatabaseQueryValue } from './PSHDatabaseQuery'
export type { default as PSHSQLDriver, PSHSQLTransactionHandle } from './PSHSQLDriver'
export type { default as PSHKeyProvider } from './PSHKeyProvider'
// Safe to re-export: PSHOpSQLiteDriver imports @op-engineering/op-sqlite lazily
// inside connect(), so importing p-shooter does not require it to be installed.
export { default as PSHOpSQLiteDriver } from './PSHOpSQLiteDriver'
export type { PSHOpSQLiteOptions } from './PSHOpSQLiteDriver'
export { setDebug } from './shared'

// --- sync (docs/adr/003-sync-layer.md) ---
export { default as PSHSyncEngine } from './sync/PSHSyncEngine'
export type { PSHSyncResult } from './sync/PSHSyncEngine'
export { default as PSHOutbox } from './sync/PSHOutbox'
export { default as PSHHybridClock } from './sync/PSHHybridClock'
export { default as PSHPostgresSchema } from './sync/PSHPostgresSchema'
export type {
  PSHChange, PSHSyncTransport, PSHConflictResolver, PSHOutboxEntry, PSHSyncConfig,
} from './sync/PSHSyncTypes'