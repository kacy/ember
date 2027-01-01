# Security policy

## Supported versions

| Version | Supported |
|---------|-----------|
| 0.5.x   | Yes       |
| < 0.5   | No        |

## Reporting a vulnerability

If you discover a security vulnerability in Ember, please report it responsibly:

1. Do not open a public issue.
2. Email the maintainers directly at kacy@kacyfortner.com, or open a private security advisory on GitHub.
3. Include a description of the vulnerability, steps to reproduce, potential impact, and any suggested fixes (optional).

We aim to respond within 48 hours and will work with you to understand and address the issue.

## Memory safety and compiler verification

Ember is written in Pith with **zero `unsafe` blocks** across the entire codebase (`src/*.pith`), enforced in CI:

- **Memory safety:** Deterministic ARC memory management eliminates buffer overflows, double-frees, and use-after-free bugs without garbage-collection pauses. Every test module runs under `PITH_QUARANTINE=1` (poison-on-free UAF detection) and builds verify zero refcount imbalances via `PITH_CHECK_COUNTS=1`.
- **Concurrency safety:** All shared mutable state is protected by compile-time checked `guard` / `locked` / `holding` mutexes, and `pith lint` checks for unguarded globals, blocking under locks, lock-order inversions, and reentrant locks.
- **Secret handling:** Encryption master keys, HMAC cluster secrets, and authentication tokens use `std.crypto.SecretBytes` (zeroized on drop) and constant-time comparison (`std.crypto.subtle`).

## Security considerations

### Network exposure

Ember binds to `127.0.0.1` by default. When exposing it to a network:

- Restrict access to trusted clients with a firewall or security group.
- Enable built-in TLS 1.3 via `--tls-port` (with optional mTLS client certificate verification via `--tls-ca-cert-file`), or terminate TLS at a trusted reverse proxy.
- Set a password with `--requirepass-file` (preferred over `--requirepass` so the password does not appear in process arguments) to require Redis-compatible `AUTH`.
- Restrict per-user commands, keys, and pub/sub channels using `ACL SETUSER` or an `--aclfile` (one `user <name> <rules...>` line per user, matching Redis syntax). Users added with `ACL SETUSER` stay in memory until written back with `ACL SAVE`; without `--aclfile`, runtime ACL changes are lost on restart.
- Keep `--protected-mode yes` (the default) as a safeguard: on non-loopback binds where the `default` user has no password, protected mode rejects remote connections on RESP, gRPC, and metrics listeners.

### Per-IP rate limiting

Ember does not implement per-IP brute-force protection natively. When exposing the server to untrusted networks, put a reverse proxy (nginx, Caddy, HAProxy) or firewall rules in front of it to rate-limit connection attempts.

### Memory limits

Configure `--maxmemory` (`EMBER_MAX_MEMORY`) in production to prevent unbounded memory growth:

```bash
ember-server --maxmemory 1G --eviction allkeys-lru
```

### Untrusted input and SSRF protection

- Command parsing rejects malformed input and enforces caps on nesting depth, array size, key length (`512 KiB`), value length (`512 MiB`), and read buffer growth (`64 MiB`).
- Pattern matching in `SCAN MATCH` and `PSUBSCRIBE` runs iteratively (`src/glob.pith`) so hostile glob patterns cannot trigger backtracking DoS.
- `MIGRATE` validates that its target `host:port` is a known peer in the cluster topology, preventing SSRF against arbitrary internal hosts.

### Persistence

When using AOF or snapshots, restrict permissions on `--data-dir`. AOF files record every write command in binary format, and snapshots store the full keyspace state. Temporary files are created with `0600` permissions via atomic writes (`fs.write_bytes_atomic_mode`).

### Encryption at rest

AES-256-GCM encryption for AOF and snapshot files is built into every `ember-server` binary. Pass `--encryption-key-file` (`EMBER_ENCRYPTION_KEY_FILE`) pointing to a 32-byte raw (or 64-char hex) key file:

```bash
# generate a 32-byte random key
dd if=/dev/urandom bs=32 count=1 > /path/to/ember.key
chmod 600 /path/to/ember.key

ember-server --data-dir ./data --appendonly --encryption-key-file /path/to/ember.key
```

Keep the following operational constraints in mind when managing encryption keys:

- Losing the key means losing the data. There is no recovery mechanism if the key file is lost, so back it up separately from `--data-dir`.
- In production, keep the key in a secrets manager (such as HashiCorp Vault or AWS Secrets Manager) instead of leaving it on the same disk as the data.
- Restrict key file permissions to `0600` (owner read/write only). On Unix, Ember refuses to start if the key file is readable or writable by group or others.
- Live in-place key rotation is not supported. `ember-server` loads `--encryption-key-file` once at startup into `SecretBytes` and never re-reads it, so replacing the file on disk and running `BGREWRITEAOF` or `BGSAVE` continues encrypting with the original in-memory key. Never delete the old key while the server is running or while backups encrypted with it remain in use.
- To rotate keys with zero downtime, bring up a replica configured with the new `--encryption-key-file` and `--appendonly`, allow full sync to complete, and cut traffic over before retiring the old node and key.
- Plaintext files are rejected when encryption is enabled. If `--encryption-key-file` is set and `--data-dir` contains unencrypted AOF or snapshot files, recovery refuses them and the server exits without modifying them. To migrate an existing unencrypted dataset, replicate it to a fresh instance started with `--encryption-key-file` and `--appendonly` (see [docs/troubleshooting.md](docs/troubleshooting.md)).

## Security updates

Security fixes ship as patch versions. Stay up to date with the latest release.
