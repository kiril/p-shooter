/**
 * Supplies the encryption key for an encrypted database.
 *
 * This is a hook rather than a built-in scheme on purpose: where the key
 * lives, and what the user has to do to release it, is an application-level
 * security decision. The library's job is to demand a key and refuse to run
 * without one, not to decide how it's guarded.
 *
 * The intended shape is a 256-bit random data encryption key (DEK) held in the
 * platform keystore -- the Keychain under
 * `kSecAccessControlBiometryCurrentSet` on iOS, a Keystore-wrapped key with
 * `setUserAuthenticationRequired(true)` on Android -- and *not* derived from
 * anything the user types. Note the Secure Enclave itself holds only P-256
 * keys and so cannot store an AES key directly; the SE-backed options are
 * Keychain access control (simpler) or an SE key that ECIES-wraps the DEK.
 *
 * See docs/adr/002-at-rest-encryption.md.
 */
export default interface PSHKeyProvider {
  /**
   * Resolves the key for the database. Called once per connection, before any
   * SQL runs on it, so this is the right place to await a biometric prompt.
   *
   * Two accepted forms, and the difference is not cosmetic:
   *
   *   - `x'<64 hex chars>'` -- SQLCipher treats this as a *raw* key and uses
   *     the bytes directly. Correct for a full-entropy DEK: PBKDF2 over
   *     256 random bits adds latency and no strength.
   *   - any other string -- treated as a passphrase and stretched with
   *     PBKDF2. Correct for a user-supplied secret.
   *
   * Rejecting here (a declined biometric prompt, an invalidated key) fails
   * the connection. That's deliberate: there is no unencrypted fallback.
   */
  key(): Promise<string>
}
