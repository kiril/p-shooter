# p-shooter

A TypeScript JSON object database for React Native, backed by SQLite, designed to mirror onto a remote
Postgres/RDS store with the same layout: a universal `json` column per row plus a small set of promoted,
indexed columns extracted from that JSON at write time.

## Install

```sh
pnpm add p-shooter
```

`react` and `react-native` are peer dependencies — install matching versions in your app.

## Usage

```ts
import { PSHDatabase } from 'p-shooter'

const db = await PSHDatabase.connect({
  name: 'my-app',
  config: {
    indices: {
      users: [{ path: 'email', unique: true }],
    },
  },
})

const users = db.col('users')
await users.save({ id: 'u1', collection: 'users', email: 'a@b.com' })
const user = await users.get('u1')
```

See `src/index.ts` for the full public API.

## Development

```sh
pnpm install
pnpm test       # jest, against an in-memory fake SQLite driver (see tests/support/FakeSQLite.ts)
pnpm lint
pnpm build
```

The real `react-native-sqlite-2` driver only runs inside a React Native runtime, so unit tests exercise
`PSHDatabase`/`PSHCollection` against `tests/support/FakeSQLite.ts`, a minimal in-memory driver that
implements the same transaction/executeSql shape. This means test coverage runs entirely under plain
Jest/Node, no device or simulator required.

## Status

Local storage layer is implemented and tested. The remote sync half (mirroring to Postgres/RDS) is still
in design — see `CODE_REVIEW_AND_PLAN.md` for the current known issues and roadmap.

## License

MIT
