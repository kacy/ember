# ember-cluster

distributed coordination for [ember](https://github.com/kacy/ember). provides cluster topology management, gossip-based failure detection, epoch-based slot ownership, and live slot migration.

## features

- slot management: 16,384 hash slots with CRC16 hashing (Redis Cluster compatible)
- topology tracking: node identity, roles (primary/replica), health status
- SWIM gossip: failure detection with configurable probe intervals and suspicion timeouts
- config epochs: slot claims spread over gossip, with higher epochs resolving conflicts
- live migration: slot resharding without downtime via `MOVED` and `ASK` redirects
- authentication: HMAC-SHA256 signing and constant-time verification for cluster transport messages
- automatic failover: replica election state machine requiring votes from a majority of all primaries (including the failed primary), ranked by replication offset

## modules

| module | description |
|--------|-------------|
| `slots` | CRC16 hash function, slot-to-node mapping, slot ranges |
| `topology` | `NodeId`, `ClusterNode`, `ClusterState`, health tracking |
| `nodes_conf` | `nodes.conf` serialization and parsing |
| `gossip` | SWIM protocol engine, dissemination queue, failure detector |
| `migration` | active slot migration and in-flight key transfer tracking |
| `message` | binary wire format for gossip and election messages |
| `error` | topology operation error types |
| `auth` | HMAC-SHA256 cluster transport authentication |
| `election` | replica failover election state machine |

## usage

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

## cluster commands

the following CLUSTER commands are supported at the protocol layer:

| command | description |
|---------|-------------|
| `CLUSTER INFO` | cluster state and configuration |
| `CLUSTER NODES` | list of cluster nodes |
| `CLUSTER SLOTS` | slot distribution across nodes |
| `CLUSTER KEYSLOT <key>` | compute slot for a key |
| `CLUSTER MYID` | local node's ID |
| `CLUSTER MEET <ip> <port>` | add a node to the cluster |
| `CLUSTER ADDSLOTS <slot>...` | assign slots to local node |
| `CLUSTER DELSLOTS <slot>...` | remove slots from local node |
| `CLUSTER SETSLOT <slot> IMPORTING/MIGRATING/NODE/STABLE` | migration control |
| `CLUSTER FORGET <node-id>` | remove a node |
| `CLUSTER REPLICATE <node-id>` | become a replica |
| `CLUSTER FAILOVER [FORCE\|TAKEOVER]` | manual failover |
| `CLUSTER COUNTKEYSINSLOT <slot>` | key count in slot |
| `CLUSTER GETKEYSINSLOT <slot> <count>` | get keys in slot |
| `ASKING` | follow ASK redirect |
| `MIGRATE <host> <port> <key> <db> <timeout> [COPY] [REPLACE] [AUTH pw \| AUTH2 user pw]` | migrate a key |

## design notes

- epoch-based configuration follows the Redis Cluster model, and each node persists its view to `nodes.conf` for restart recovery
- cluster mode is wired directly into `ember-server` with gossip, slot routing, `MOVED`/`ASK` redirects, live migration, replication, and automatic failover

## related crates

| crate | what it does |
|-------|-------------|
| [emberkv-core](../ember-core) | storage engine, keyspace, sharding |
| [ember-protocol](../ember-protocol) | RESP3 parsing and command dispatch |
| [ember-persistence](../ember-persistence) | AOF, snapshots, and crash recovery |
| [ember-server](../ember-server) | TCP server and connection handling |
| [ember-client](../ember-client) | async Rust RESP3 client library |
| [emberkv-cli](../ember-cli) | interactive CLI client (REPL, cluster subcommands, benchmark) |
