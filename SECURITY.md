# security policy

## supported versions

| version | supported |
|---------|-----------|
| 0.4.x   | yes       |
| < 0.4   | no        |

## reporting a vulnerability

if you discover a security vulnerability in ember, please report it responsibly:

1. **do not** open a public issue
2. email the maintainers directly at kacy@kacyfortner.com (or open a private security advisory on github)
3. include:
   - a description of the vulnerability
   - steps to reproduce
   - potential impact
   - any suggested fixes (optional)

we aim to respond within 48 hours and will work with you to understand and address the issue.

## security considerations

### network exposure

ember binds to `127.0.0.1` by default. if you expose it to a network:

- use a firewall to restrict access to trusted clients
- consider running behind a reverse proxy with TLS termination
- use `--requirepass` for password authentication (redis-compatible AUTH command)
- add per-user command and key permissions with `ACL SETUSER`, or load users at startup from `--aclfile` (one `user <name> <rules...>` line per user, as in redis). users added with `ACL SETUSER` live in memory only and are lost on restart
- TLS is available via `--tls-port`, with optional mTLS for client certificates

### per-ip rate limiting

ember does not implement per-ip brute-force protection natively. when exposing the server to untrusted networks, use a reverse proxy (nginx, caddy, haproxy) or firewall rules to rate-limit connection attempts.

### memory limits

always configure `--max-memory` in production to prevent unbounded memory growth:

```bash
ember-server --max-memory 1G --eviction-policy allkeys-lru
```

### untrusted input

- command parsing is defensive and rejects malformed input
- buffer sizes are capped to prevent memory exhaustion attacks
- pattern matching (SCAN MATCH) uses an iterative algorithm to avoid regex DOS

### persistence

if using AOF or snapshots:

- ensure the data directory has appropriate permissions
- aof files contain all write commands in binary format
- snapshots contain the full keyspace state

### encryption at rest

ember supports optional AES-256-GCM encryption for AOF and snapshot files. enable it by building with `--features encryption` and passing `--encryption-key-file`:

```bash
# generate a 32-byte random key
dd if=/dev/urandom bs=32 count=1 > /path/to/ember.key
chmod 600 /path/to/ember.key

ember-server --data-dir ./data --appendonly --encryption-key-file /path/to/ember.key
```

key management considerations:

- key loss means data loss. there is no recovery mechanism if the key file is lost, so back it up separately from your data directory.
- in production, store the key in a secrets manager (such as HashiCorp Vault or AWS Secrets Manager) rather than keeping it on the same disk as the data.
- restrict the key file permissions to `0600` (owner read/write only). on Unix, ember refuses to start if the key file is readable or writable by group or others.
- live in-place key rotation is not supported. `ember-server` loads `--encryption-key-file` once at startup and never re-reads it, so replacing the file on disk and running `BGREWRITEAOF` or `BGSAVE` continues encrypting with the original in-memory key. never delete the old key while the server is running or while any data files or backups encrypted with it still exist. to rotate keys offline, stop `ember-server`, re-encrypt the data directory with `--rotate-key`, restart with the new key, and retire the old key once verified:

  ```bash
  ember-server --rotate-key \
    --data-dir ./data \
    --encryption-key-file /path/to/old.key \
    --new-encryption-key-file /path/to/new.key

  ember-server --data-dir ./data --appendonly --encryption-key-file /path/to/new.key
  ```

  `--rotate-key` acquires the data directory lock, stages and verifies every file under the new key before swapping them into place, and leaves the existing files untouched if any check fails. for zero-downtime rotation, bring up a replica configured with the new key and cut traffic over before retiring the old key.
- plaintext files are not read when encryption is enabled. if `--encryption-key-file` is set and `data-dir` contains unencrypted AOF or snapshot files, recovery refuses them and the server exits without modifying them. to migrate an existing unencrypted dataset, replicate it to a fresh instance started with `--encryption-key-file` and `--appendonly` (see [docs/troubleshooting.md](docs/troubleshooting.md)).

## security updates

security fixes are released as patch versions. we recommend staying up to date with the latest release.
