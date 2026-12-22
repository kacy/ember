# ember-cluster

Distributed coordination library for [Ember](https://github.com/kacy/ember), implementing cluster topology tracking, SWIM gossip failure detection, epoch-based slot ownership, and live slot migration.

## Overview

- 16,384 hash slots with CRC16 hashing, matching the Redis Cluster slot map.
- Cluster topology tracking for node identity, primary and replica roles, and health status.
- SWIM gossip failure detection with configurable probe intervals and suspicion timeouts, epidemic relay of `RoleChanged` and `SlotsChanged` updates, periodic `local_role` and `local_slots` anti-entropy on `Ping`/`Ack`, and separate `role_incarnations` tracking to stop stale role or empty slot flips.
- Config epochs propagated over gossip so higher epochs resolve conflicting slot claims.
- Live slot resharding without downtime via `MOVED` and `ASK` redirects.
- HMAC-SHA256 message signing and constant-time verification for cluster transport authentication.
- Automatic failover via a replica election state machine requiring votes from a majority of all primaries (including the failed primary), ranked by replication offset.

## Modules

| Module | Description |
|--------|-------------|
| `slots` | CRC16 hash function, slot-to-node mapping, slot ranges |
| `topology` | `NodeId`, `ClusterNode`, `ClusterState`, health tracking |
| `nodes_conf` | `nodes.conf` serialization and parsing |
| `gossip` | SWIM protocol engine, dissemination queue, failure detector |
| `migration` | Active slot migration and in-flight key transfer tracking |
| `message` | Binary wire format for gossip and election messages |
| `error` | Topology operation error types |
| `auth` | HMAC-SHA256 cluster transport authentication |
| `election` | Replica failover election state machine |

## Usage

```rust
use ember_cluster::{ClusterState, ClusterNode, NodeId, key_slot};

// create a single-node cluster
let node_id = NodeId::new();
let node = ClusterNode::new_primary(node_id, "127.0.0.1:6379".parse().unwrap());
let cluster = ClusterState::single_node(node);

// route a key to its slot
let slot = key_slot(b"mykey");
assert!(cluster.owns_slot(slot));
```

## Cluster commands

The following cluster commands are supported at the protocol layer:

| Command | Description |
|---------|-------------|
| `CLUSTER INFO` | Cluster state and configuration |
| `CLUSTER NODES` | List of cluster nodes |
| `CLUSTER SLOTS` | Slot distribution across nodes |
| `CLUSTER KEYSLOT <key>` | Compute the hash slot for a key |
| `CLUSTER MYID` | Local node's ID |
| `CLUSTER MEET <ip> <port>` | Add a node to the cluster |
| `CLUSTER ADDSLOTS <slot>...` | Assign slots to the local node |
| `CLUSTER ADDSLOTSRANGE <start> <end>` | Assign a contiguous slot range to the local node |
| `CLUSTER DELSLOTS <slot>...` | Remove slots from the local node |
| `CLUSTER SETSLOT <slot> IMPORTING/MIGRATING/NODE/STABLE` | Slot migration control |
| `CLUSTER FORGET <node-id>` | Remove a node from the cluster |
| `CLUSTER REPLICATE <node-id>` | Configure this node as a replica |
| `CLUSTER REPLICAS <node-id>` | List replicas of a primary |
| `CLUSTER FAILOVER [FORCE\|TAKEOVER]` | Trigger a manual failover |
| `CLUSTER COUNTKEYSINSLOT <slot>` | Count keys in a slot |
| `CLUSTER GETKEYSINSLOT <slot> <count>` | Return keys in a slot |
| `ASKING` | Follow an `ASK` redirect |
| `MIGRATE <host> <port> <key> <db> <timeout> [COPY] [REPLACE] [AUTH pw \| AUTH2 user pw]` | Migrate a key to another node |

## Design notes

- Epoch-based configuration follows the Redis Cluster model, and each node persists its view to `nodes.conf` for restart recovery.
- `GossipEngine` tracks `role_incarnations` separately from `MemberState::incarnation` so liveness `Alive` updates cannot mask pending `RoleChanged` anti-entropy, stale `Welcome` entries do not certify outdated roles, and empty `SlotsChanged` updates do not flip a replica back to primary.
- Cluster mode is wired directly into `ember-server` with gossip, slot routing, `MOVED`/`ASK` redirects, live migration, replication, and automatic failover.

## Related crates

| Crate | Description |
|-------|-------------|
| [emberkv-core](https://github.com/kacy/ember/blob/main/crates/ember-core/README.md) | Storage engine, keyspace, sharding |
| [ember-protocol](https://github.com/kacy/ember/blob/main/crates/ember-protocol/README.md) | RESP3 parsing and command dispatch |
| [ember-persistence](https://github.com/kacy/ember/blob/main/crates/ember-persistence/README.md) | AOF, snapshots, and crash recovery |
| [ember-server](https://github.com/kacy/ember/blob/main/crates/ember-server/README.md) | TCP server and connection handling |
| [ember-client](https://github.com/kacy/ember/blob/main/crates/ember-client/README.md) | Async Rust RESP3 client library |
| [emberkv-cli](https://github.com/kacy/ember/blob/main/crates/ember-cli/README.md) | Interactive CLI client (REPL, `doctor`, cluster subcommands, benchmark) |
