# emberkv-cli

interactive command-line client for [ember](https://github.com/kacy/ember). tokenizes input, sends RESP3 frames over TCP or TLS, and pretty-prints responses without client-side command validation.

## usage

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
```

## TLS

connect to a TLS-enabled server (for example on `--tls-port 6381`):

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

## options

| flag | default | description |
|------|---------|-------------|
| `-H`, `--host` | `127.0.0.1` | server hostname |
| `-p`, `--port` | `6379` | server port |
| `-a`, `--password` | none | password for AUTH (also `EMBER_PASSWORD`) |
| `--password-file` | none | path to file containing AUTH password (also `EMBER_PASSWORD_FILE`) |
| `--tls` | false | enable TLS for the connection |
| `--tls-ca-cert` | none | path to CA certificate (PEM) for server verification (enables TLS) |
| `--tls-insecure` | false | skip server certificate verification (enables TLS) |

## repl features

- dynamic command and subcommand catalog derived directly from `ember_protocol::command::table` (`COMMAND_TABLE`), overlaid with curated argument synopses and summaries (new protocol commands appear automatically with fallback examples and ACL-inferred groups)
- tab completion for all protocol command names and subcommands
- syntax highlighting (known commands in cyan, unknown in red, quoted strings in green)
- inline argument hints as you type
- command history persisted to `~/.emberkv_history` (excluding commands carrying credentials)
- inline help (`help` for all commands, `help SET` for details)
- automatic reconnection if the server disconnects
- double and single quoted arguments with backslash escapes
- 5s connect timeout and 10s read timeout to avoid hanging

## doctor

check server health and print a one-shot diagnostic report:

```bash
ember-cli doctor
ember-cli -H 10.0.0.1 -p 6379 -a mypassword doctor
ember-cli -p 6381 --tls --tls-ca-cert /path/to/ca.pem doctor
```

`doctor` connects, measures `PING` latency, fetches `INFO`, `DBSIZE`, `SLOWLOG LEN`, and `CLUSTER INFO`, and prints server metadata, client utilization, memory (used, RSS, limit), keyspace/slowlog counts, command/connection/hit-rate/eviction/OOM stats, persistence state, and cluster health. it prints `[WARN]` lines for OOM rejections, failed `BGSAVE` or `BGREWRITEAOF` runs, client usage at or above 90% of `maxclients`, and non-`ok` cluster state, and exits non-zero if connecting, authenticating, or running core commands fails.

## cluster subcommands

manage a cluster directly from the CLI without manually typing `CLUSTER` commands:

```bash
ember-cli cluster info
ember-cli cluster nodes
ember-cli cluster slots
ember-cli cluster keyslot mykey
ember-cli cluster myid
ember-cli cluster meet 10.0.0.1 6379
ember-cli cluster forget <node-id>
ember-cli cluster addslots 0 1 2 3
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
```

## built-in benchmark

run a built-in benchmark with pipelining support and latency percentile reporting:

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

| flag | default | description |
|------|---------|-------------|
| `-n`, `--requests` | `100,000` | total number of requests |
| `-c`, `--clients` | `50` | concurrent client connections |
| `-P`, `--pipeline` | `1` | commands per pipeline batch |
| `-d`, `--data-size` | `64` | value payload size in bytes |
| `-t`, `--tests` | `set,get` | comma-separated workloads (`set`, `get`, `ping`, etc.) |
| `--keyspace` | `100,000` | number of unique keys |
| `-q`, `--quiet` | false | only print summary lines |

output:

```
=== ember benchmark ===
server:     127.0.0.1:6379
requests:   100,000
clients:    50
pipeline:   16
data size:  64 bytes

SET: 523,809 rps    p50: 120us  p99: 410us  p99.9: 1.23ms  max: 4.56ms
GET: 612,345 rps    p50: 100us  p99: 380us  p99.9: 1.01ms  max: 3.21ms
```

## local commands

these are handled by the client and not sent to the server:

| command | description |
|---------|-------------|
| `help` | show all commands grouped by category |
| `help <command>` | show usage for a specific command |
| `quit` / `exit` | exit the REPL |
| `clear` | clear the terminal screen |

## related crates

| crate | what it does |
|-------|-------------|
| [emberkv-core](../ember-core) | storage engine, keyspace, sharding |
| [ember-protocol](../ember-protocol) | RESP3 parsing and command dispatch |
| [ember-persistence](../ember-persistence) | AOF, snapshots, and crash recovery |
| [ember-server](../ember-server) | TCP server and connection handling |
| [ember-cluster](../ember-cluster) | distributed coordination |
| [ember-client](../ember-client) | async Rust RESP3 client library |
