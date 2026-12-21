# Security policy

## Supported versions

| Version | Supported |
|---------|-----------|
| 0.4.x   | Yes       |
| < 0.4   | No        |

## Reporting a vulnerability

If you discover a security vulnerability in Ember, please report it responsibly:

1. Do not open a public issue.
2. Email the maintainers directly at kacy@kacyfortner.com, or open a private security advisory on GitHub.
3. Include a description of the vulnerability, steps to reproduce, potential impact, and any suggested fixes (optional).

We aim to respond within 48 hours and will work with you to understand and address the issue.

## Security considerations

### Network exposure

Ember binds to `127.0.0.1` by default. When exposing it to a network:

- Restrict access to trusted clients with a firewall or security group.
- Consider terminating TLS at a reverse proxy, or enable built-in TLS via `--tls-port` (with optional mTLS client certificate verification).
- Set a password with `--requirepass` (or `--requirepass-file` so the password does not appear in process arguments) to require Redis-compatible `AUTH`.
- Restrict per-user commands, keys, and pub/sub channels using `ACL SETUSER` or an `--aclfile` (one `user <name> <rules...>` line per user, matching Redis syntax). Users added with `ACL SETUSER` stay in memory until written back with `ACL SAVE`; without `--aclfile`, runtime ACL changes are lost on restart.
- Keep `--protected-mode` enabled (the default) as a safeguard: on non-loopback binds where the `default` user has no password, protected mode rejects remote connections on RESP, gRPC, and metrics ports.

### Per-IP rate limiting

Ember does not implement per-IP brute-force protection natively. When exposing the server to untrusted networks, put a reverse proxy (nginx, Caddy, HAProxy) or firewall rules in front of it to rate-limit connection attempts.

### Memory limits

Configure `--max-memory` in production to prevent unbounded memory growth:

```bash
ember-server --max-memory 1G --eviction-policy allkeys-lru
```

### Untrusted input

Command parsing rejects malformed input and enforces caps on nesting depth, array size, bulk string length, and buffer sizes to prevent memory exhaustion. Pattern matching in `SCAN MATCH` runs iteratively so hostile glob patterns cannot trigger regex backtracking DoS.

### Persistence

When using AOF or snapshots, restrict permissions on `data-dir`. AOF files record every write command in binary format, and snapshots store the full keyspace state.

### Encryption at rest

Ember supports optional AES-256-GCM encryption for AOF and snapshot files. Build with `--features encryption` and pass `--encryption-key-file`:

```bash
# generate a 32-byte random key
dd if=/dev/urandom bs=32 count=1 > /path/to/ember.key
chmod 600 /path/to/ember.key

ember-server --data-dir ./data --appendonly --encryption-key-file /path/to/ember.key
```

Keep the following operational constraints in mind when managing encryption keys:

- Losing the key means losing the data. There is no recovery mechanism if the key file is lost, so back it up separately from `data-dir`.
- In production, keep the key in a secrets manager (such as HashiCorp Vault or AWS Secrets Manager) instead of leaving it on the same disk as the data.
- Restrict key file permissions to `0600` (owner read/write only). On Unix, Ember refuses to start if the key file is readable or writable by group or others.
- Live in-place key rotation is not supported. `ember-server` loads `--encryption-key-file` once at startup and never re-reads it, so replacing the file on disk and running `BGREWRITEAOF` or `BGSAVE` continues encrypting with the original in-memory key. Never delete the old key while the server is running or while any data files or backups encrypted with it remain in use.
- To rotate keys offline, stop `ember-server`, re-encrypt the data directory with `--rotate-key`, restart with the new key, and retire the old key once verified:

  ```bash
  ember-server --rotate-key \
    --data-dir ./data \
    --encryption-key-file /path/to/old.key \
    --new-encryption-key-file /path/to/new.key

  ember-server --data-dir ./data --appendonly --encryption-key-file /path/to/new.key
  ```

  `--rotate-key` acquires `data-dir/.lock`, stages and verifies every file under the new key before swapping them into place, and leaves existing files untouched if any check fails. For zero-downtime rotation, bring up a replica configured with the new key and cut traffic over before retiring the old key.
- Plaintext files are rejected when encryption is enabled. If `--encryption-key-file` is set and `data-dir` contains unencrypted AOF or snapshot files, recovery refuses them and the server exits without modifying them. To migrate an existing unencrypted dataset, replicate it to a fresh instance started with `--encryption-key-file` and `--appendonly` (see [docs/troubleshooting.md](docs/troubleshooting.md)).

## Security updates

Security fixes ship as patch versions. Stay up to date with the latest release.
