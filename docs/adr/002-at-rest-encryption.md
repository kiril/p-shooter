# ADR 002 — At-rest encryption via SQLCipher, with a biometry-gated key

**Status:** Proposed — not implemented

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
   on first open and never derived from a user secret. Passed as a raw key
   (`PRAGMA key = "x'<64 hex>'"`) so SQLCipher skips its PBKDF2 step — the DEK
   is already full-entropy, so stretching it buys nothing.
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

CJIS requires a **FIPS 140-2/3 validated** cryptographic module, which is a
stronger claim than "uses AES-256". SQLCipher Community is built on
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

## Consequences

- Losing the DEK means losing the data — there is no recovery path by design.
  `BiometryCurrentSet` *invalidates the Keychain item when biometric enrollment
  changes* (a new fingerprint enrolled, Face ID reset). That is the correct
  security property and a genuine data-loss risk. An app that cannot tolerate
  it needs a second, separately-protected escrow copy of the DEK, which is a
  consumer decision, not ours.
- `PRAGMA key` must be the first statement on a connection, before any other
  SQL. This constrains driver initialization ordering.
- Key rotation is `PRAGMA rekey`, which rewrites every page. Fine at these
  sizes; needs to be interruption-safe.
- Native driver swap means the test seam becomes more valuable, not less:
  `FakeSQLite` (node:sqlite) stays unencrypted, so encryption needs its own
  integration coverage on-device. Unit tests cannot cover it.
- Encryption is at rest only. Sync payloads leave the device outside this
  boundary — see ADR 003.

## Open questions

1. Does the biometric prompt belong on every open, or once per app session
   with the DEK cached in native memory? Per-open is stronger; per-session is
   what users will expect. Probably a `PSHKeyProvider` policy knob.
2. What happens to a database whose DEK was invalidated mid-session — hard
   error, or a `onKeyInvalidated` hook so the app can re-provision and re-sync
   from remote?
