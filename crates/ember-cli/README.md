# emberkv-cli

Interactive command-line client for [Ember](https://github.com/kacy/ember). The CLI tokenizes user input, sends RESP3 frames over TCP or TLS, and formats server replies without client-side command validation. The Cargo package is `emberkv-cli` and installs the `ember-cli` binary.

## Usage

```bash
# start interactive REPL (connects to 127.0.0.1:6379)
ember-cli

# connect to a specific host and port
ember-cli -H 10.0.0.1 -p 6379

# authenticate (or set EMBER_PASSWORD / --password-file)
ember-cli -a mypassword

# one-shot mode: run a single command and exit
ember-cli PING
ember-cli SET greeting hello
ember-cli GET greeting

# quoted strings work in both modes
ember-cli SET msg "hello world"

# health check and diagnostic snapshot
ember-cli doctor

# poll a key every 1000ms and print changes
ember-cli watch mykey 1000
```

When standard input is not a terminal, `ember-cli` reads and runs commands in batch mode.

## TLS

Connect to a TLS-enabled server (for example on `--tls-port 6381`):

```bash
# with system CA trust store
ember-cli -p 6381 --tls PING

# with a custom CA certificate (--tls-ca-cert enables TLS automatically)
ember-cli -p 6381 --tls-ca-cert /path/to/ca.pem PING

# skip certificate verification (self-signed certs, development only)
ember-cli -p 6381 --tls-insecure PING

# REPL over TLS
ember-cli -p 6381 --tls-insecure

# benchmark over TLS
ember-cli -p 6381 --tls-insecure benchmark -n 10000
```

## Options

| Flag | Default | Description |
|------|---------|-------------|
| `-H`, `--host` | `127.0.0.1` | Server hostname |
| `-p`, `--port` | `6379` | Server port |
| `-a`, `--password` | None | Password for `AUTH` (also `EMBER_PASSWORD`) |
| `--password-file` | None | Path to a file containing the `AUTH` password (also `EMBER_PASSWORD_FILE`) |
| `--tls` | `false` | Enable TLS for the connection |
| `--tls-ca-cert` | None | Path to a PEM CA certificate for server verification (enables TLS) |
| `--tls-insecure` | `false` | Skip server certificate verification (enables TLS) |

## REPL behavior

- Dynamic command and subcommand catalog derived from `ember_protocol::command::table` (`COMMAND_TABLE`), overlaid with argument synopses and summaries (new protocol commands appear automatically with fallback examples and ACL-inferred groups).
- Tab completion for all protocol command names and subcommands.
- Syntax highlighting (known commands in cyan, unknown in red, quoted strings in green).
- Inline argument hints while typing.
- Command history saved to `~/.emberkv_history` (commands carrying credentials are excluded).
- Inline help (`help` for all commands, `help SET` for details).
- Automatic reconnection when the server drops the connection.
- Double-quoted and single-quoted arguments with backslash escapes.
- 5-second connect timeout and 10-second read timeout.

## Doctor

Check server health and print a one-shot diagnostic report:

```bash
ember-cli doctor
ember-cli -H 10.0.0.1 -p 6379 -a mypassword doctor
ember-cli -p 6381 --tls --tls-ca-cert /path/to/ca.pem doctor
```

`doctor` connects to the server, measures `PING` latency, queries `INFO`, `DBSIZE`, `SLOWLOG LEN`, and `CLUSTER INFO`, and prints server metadata, client usage, memory (used, RSS, limit), keyspace and slowlog counts, command/connection/hit-rate/eviction/OOM stats, persistence status, and cluster health. It emits `[WARN]` lines for OOM rejections, failed `BGSAVE` or `BGREWRITEAOF` runs, client usage at or above 90% of `maxclients`, and non-`ok` cluster state. It exits non-zero if connecting, authenticating, or running the core diagnostic commands fails.

## Cluster subcommands

Manage a cluster directly from the CLI without typing raw `CLUSTER` commands:

```bash
ember-cli cluster info
ember-cli cluster nodes
ember-cli cluster slots
ember-cli cluster keyslot mykey
ember-cli cluster myid
ember-cli cluster meet 10.0.0.1 6379
ember-cli cluster forget <node-id>
ember-cli cluster addslots 0 1 2 3
ember-cli cluster addslotsrange 0 5460
ember-cli cluster delslots 100 200
ember-cli cluster setslot 42 importing <node-id>
ember-cli cluster setslot 42 migrating <node-id>
ember-cli cluster setslot 42 node <node-id>
ember-cli cluster setslot 42 stable
ember-cli cluster replicate <node-id>
ember-cli cluster failover --force
ember-cli cluster failover --takeover
ember-cli cluster countkeysinslot 42
ember-cli cluster getkeysinslot 42 10
ember-cli cluster create 127.0.0.1:6379 127.0.0.1:6380 127.0.0.1:6381
ember-cli cluster check 127.0.0.1:6379
ember-cli cluster reshard 127.0.0.1:6379 --slots 100 --from <src-id> --to <dst-id>
ember-cli cluster rebalance 127.0.0.1:6379
```

## Built-in benchmark

Run a built-in benchmark with pipelining and latency percentile reporting:

```bash
# basic benchmark (100k requests, 50 clients)
ember-cli benchmark

# high-throughput test with pipelining
ember-cli benchmark -n 1000000 -c 50 -P 16

# test specific workloads
ember-cli benchmark -t set,get,ping

# customize data size and keyspace
ember-cli benchmark -d 128 --keyspace 1000000

# quiet mode: summary lines only
ember-cli benchmark -q
```

| Flag | Default | Description |
|------|---------|-------------|
| `-n`, `--requests` | `100,000` | Total number of requests |
| `-c`, `--clients` | `50` | Concurrent client connections |
| `-P`, `--pipeline` | `1` | Commands per pipeline batch |
| `-d`, `--data-size` | `64` | Value payload size in bytes |
| `-t`, `--tests` | `set,get` | Comma-separated workloads (`ping`, `set`, `get`, `multi`, `lpush`, `sadd`, `zadd`, `hset`, `hget`) |
| `--keyspace` | `100,000` | Number of unique keys |
| `-q`, `--quiet` | `false` | Print summary lines only |

Sample output:

```text
=== ember benchmark ===
server:     127.0.0.1:6379
requests:   100,000
clients:    50
pipeline:   16
data size:  64 bytes

SET: 523,809 rps    p50: 120us  p99: 410us  p99.9: 1.23ms  max: 4.56ms
GET: 612,345 rps    p50: 100us  p99: 380us  p99.9: 1.01ms  max: 3.21ms
```

## Local commands

These commands run inside the REPL and are not sent to the server:

| Command | Description |
|---------|-------------|
| `help` | Show all commands grouped by category |
| `help <command>` | Show usage for a specific command |
| `quit` / `exit` | Exit the REPL |
| `clear` | Clear the terminal screen |

## Related crates

| Crate | Description |
|-------|-------------|
| [emberkv-core](https://github.com/kacy/ember/blob/main/crates/ember-core/README.md) | Storage engine, keyspace, sharding |
| [ember-protocol](https://github.com/kacy/ember/blob/main/crates/ember-protocol/README.md) | RESP3 parsing and command dispatch |
| [ember-persistence](https://github.com/kacy/ember/blob/main/crates/ember-persistence/README.md) | AOF, snapshots, and crash recovery |
| [ember-server](https://github.com/kacy/ember/blob/main/crates/ember-server/README.md) | TCP server and connection handling |
| [ember-cluster](https://github.com/kacy/ember/blob/main/crates/ember-cluster/README.md) | Distributed coordination |
| [ember-client](https://github.com/kacy/ember/blob/main/crates/ember-client/README.md) | Async Rust RESP3 client library |
