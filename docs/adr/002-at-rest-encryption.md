# ADR 002 — At-rest encryption via SQLCipher, with a biometry-gated key

**Status:** Partially implemented — driver and key seam landed; SQLCipher build
configuration and on-device verification outstanding.

## Context

p-shooter needs strong at-rest encryption, with the database key protected by
platform hardware and releasable only behind a biometric check (Secure Enclave
on iOS, Keystore/StrongBox on Android).

The current driver cannot do this at all. `react-native-sqlite-2` links the
**system** `libsqlite3` on iOS (`s.library = "sqlite3"` in its podspec), which
has no encryption hooks and cannot be given any. So a driver swap is required
regardless of which encryption approach we pick. The `PSHSQLDriver` interface
added in Phase 1 is the seam that makes this a contained change.

## The decision that shapes everything else

There are two places encryption can sit, and they are **not** interchangeable —
they differ in whether ADR 001 survives.

| Approach | Effect on realized columns |
|---|---|
| **SQLCipher** — transparent page-level encryption *below* the SQL layer. SQLite sees plaintext; the file on disk is ciphertext. | ✅ `json_extract`, generated columns and indexes all work unchanged. |
| **Application-layer AES on the `json` blob** — encrypt before handing it to SQLite. | ❌ SQLite sees ciphertext. `json_extract` cannot read it, so generated columns are impossible and index columns would have to be extracted in app code *and* would sit on disk in plaintext next to the encrypted blob. |

There's a second, less obvious point in SQLCipher's favour. Because it encrypts
whole pages, the **index b-trees are encrypted too**. Those b-trees contain the
promoted field values — exactly the PII most worth indexing. Under app-layer
encryption the blob would be protected while the index leaked its contents.

**Decision: SQLCipher.** Application-layer encryption is rejected.

## Decision

1. **Driver:** replace `react-native-sqlite-2` with
   `@op-engineering/op-sqlite` built against SQLCipher, behind the existing
   `PSHSQLDriver` interface. It bundles SQLite on both platforms, which also
   removes the OS-dependent iOS version floor noted in ADR 001.
2. **Cipher:** SQLCipher 4 defaults — AES-256-CBC with HMAC-SHA512 page
   authentication.
3. **Key material:** a 256-bit random data encryption key (DEK), generated
   on first open and never derived from a user secret. Supplied in the raw-key
   form `x'<64 hex>'`, which SQLCipher uses directly rather than stretching —
   the DEK is already full-entropy, so PBKDF2 over it buys nothing.

   *Correction to this ADR's first draft:* the key is **not** applied with
   `PRAGMA key`. op-sqlite calls `sqlite3_key_v2()` directly
   (`cpp/OPBridge.cpp`), passing the key as a counted buffer. This is strictly
   better — it removes the SQL-injection shape a `PRAGMA key = '...'` string
   would have — and it means the "PRAGMA key must be the first statement"
   ordering constraint is handled inside op-sqlite rather than being ours to
   enforce.
4. **Key custody:** the DEK lives in the platform keystore, never in app
   storage and never written to JS-reachable state beyond the call that opens
   the database.
   - **iOS:** Keychain item, `kSecAttrAccessibleWhenUnlockedThisDeviceOnly`,
     with `kSecAccessControlBiometryCurrentSet`. Note the Secure Enclave itself
     holds only P-256 keys, so it cannot store an AES key directly. Two shapes
     are possible: rely on Keychain access control (SE-enforced policy, much
     simpler), or generate an SE P-256 key and ECIES-wrap the DEK with it. Start
     with the former.
   - **Android:** Keystore AES key (StrongBox where available) with
     `setUserAuthenticationRequired(true)`, used to wrap the DEK. Unlike the
     Secure Enclave, Keystore can hold symmetric keys directly.
5. **Consumer API:** a key-provider hook rather than a hardcoded path, so an
   app can supply its own custody scheme:
   ```ts
   interface PSHKeyProvider {
     // Resolves the raw DEK, prompting for biometrics if the platform requires it.
     key(): Promise<Uint8Array>
   }
   ```
   `PSHSQLDriver` gains an optional provider; a database opened without one is
   unencrypted, so this is additive for existing consumers.

## Explicitly out of scope: FIPS validation

Some regimes, CJIS among them, call for **FIPS 140-2/3 validated** cryptographic
modules, which is a stronger claim than "uses AES-256". SQLCipher Community is built on
non-validated OpenSSL, so **this design is deliberately not CJIS-audit
compliant.** It is strong, conventional cryptography; it is not validated
cryptography, and we should not describe it as CJIS-compliant anywhere
user-facing.

Reaching a validated posture later means one of:

- a commercial SQLCipher FIPS build (Zetetic licensing) — preserves this
  design wholesale; or
- platform crypto (Apple corecrypto, Android Conscrypt), which are validated
  but only reachable at the application layer — and that **breaks ADR 001**.

Structuring key custody behind `PSHKeyProvider` keeps option one cheap. Option
two would be a re-architecture, not a swap.

## Node and Electron

`PSHBetterSQLiteDriver` applies the same decision off mobile, over
`better-sqlite3-multiple-ciphers`: SQLCipher 4 format, a `PSHKeyProvider`, and
the same fail-closed rule. That package's cipher is a separate implementation
(SQLite3 Multiple Ciphers), equally not FIPS validated.

- SQLite ignores pragmas it doesn't know, so this one could fail open too. The
  driver reads `PRAGMA cipher` back before it sets the key.
- Keying never reports a wrong key. The driver reads `sqlite_master` before
  `connect()` returns, so a wrong key fails there and not on the first query.
- It lives in its own entry point, `p-shooter/node`. Metro resolves dynamic
  `import()` targets at build time, so naming a Node native module in the main
  bundle would break React Native builds that don't install it.
- It loads in plain Node, so its tests run the real cipher.

## Consequences

- Losing the DEK means losing the data — there is no recovery path by design.
  `BiometryCurrentSet` *invalidates the Keychain item when biometric enrollment
  changes* (a new fingerprint enrolled, Face ID reset). That is the correct
  security property and a genuine data-loss risk. An app that cannot tolerate
  it needs a second, separately-protected escrow copy of the DEK, which is a
  consumer decision, not ours.
- **op-sqlite fails *open*, so the driver must fail closed.** The
  `sqlite3_key_v2()` call sits behind `#ifdef OP_SQLITE_USE_SQLCIPHER`. In a
  build without SQLCipher, `encryptionKey` is silently ignored and the database
  opens in plaintext — no error, no warning, anywhere. Since SQLCipher is a
  *compilation target* selected by the consuming app's own op-sqlite
  configuration, it is entirely possible to ship a release believing the store
  is encrypted when it is not.

  `PSHOpSQLiteDriver.connect()` therefore checks `isSQLCipher()` and refuses to
  open when a `keyProvider` was supplied but the build cannot honour it. A
  security guarantee that fails open is worse than none, because nobody goes
  looking for it. This is the single most important line in the driver and it
  has a dedicated test.
- Key rotation is `PRAGMA rekey`, which rewrites every page. Fine at these
  sizes; needs to be interruption-safe.
- Native driver swap means the test seam becomes more valuable, not less:
  `FakeSQLite` (node:sqlite) stays unencrypted, so encryption needs its own
  integration coverage on-device. Unit tests cannot cover the cipher itself —
  they cover the adapter logic and the fail-closed guard, with op-sqlite mocked.
- **Packaging.** `@op-engineering/op-sqlite` is an *optional* peer dependency,
  imported lazily inside `connect()` and described by local structural types
  rather than imported ones, so neither the barrel import nor the generated
  `dist/index.d.ts` requires it to be installed. This surfaced a pre-existing
  rollup bug: `external` listed only react/react-native, so every other
  dependency — including both native-module wrappers — was being *inlined* into
  the published bundle. Externals are now derived from package.json
  (275KB → 48KB).
- Encryption is at rest only. Sync payloads leave the device outside this
  boundary — see ADR 003.

## Still outstanding

- ~~`react-native-sqlite-2` remains a hard `dependencies` entry~~ **Done in
  0.2.0.** Both drivers are optional peers now. `PSHSQLiteWrapper` loads the
  native module with a dynamic `import()` inside `connect()` and takes its
  types with `import type`, so nothing is statically imported and the bundled
  output keeps the import dynamic (verified against `dist/`) rather than
  letting `inlineDynamicImports` hoist it. This took the production dependency
  tree from 28 advisories to zero — they all arrived via
  `react-native-sqlite-2` → `websql` → `sqlite3` → `node-gyp` → `tar`.
- Nothing here has run on a device. The cipher, the Keychain/Keystore access
  control, and the biometric prompt all need on-device verification; the unit
  tests deliberately stop at the adapter boundary.

## Open questions

1. Does the biometric prompt belong on every open, or once per app session
   with the DEK cached in native memory? Per-open is stronger; per-session is
   what users will expect. Probably a `PSHKeyProvider` policy knob.
2. What happens to a database whose DEK was invalidated mid-session — hard
   error, or a `onKeyInvalidated` hook so the app can re-provision and re-sync
   from remote?
