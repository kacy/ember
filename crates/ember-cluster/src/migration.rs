//! Live slot migration state tracking for cluster resharding.
//!
//! Tracks Redis-compatible slot migration states so slots can move between
//! nodes without downtime:
//!
//! 1. Target marks slot as `IMPORTING` from source
//! 2. Source marks slot as `MIGRATING` to target
//! 3. `MIGRATE` moves keys one at a time, copying each key to the target with
//!    `RESTORE` and then deleting it on the source
//! 4. While `MIGRATE` copies a key, commands for it receive `TRYAGAIN`; once
//!    the key has moved, commands receive an `ASK` redirect to the target
//! 5. `CLUSTER SETSLOT <slot> NODE` assigns ownership to the target at a new
//!    config epoch
//!
//! # Protocol Sequence
//!
//! ```text
//! // On target node:
//! CLUSTER SETSLOT 100 IMPORTING <source-node-id>
//!
//! // On source node:
//! CLUSTER SETSLOT 100 MIGRATING <target-node-id>
//!
//! // Migrate keys (repeated for each key in slot):
//! MIGRATE <target-host> <target-port> <key> 0 5000
//!
//! // Finalize on both nodes:
//! CLUSTER SETSLOT 100 NODE <target-node-id>
//! ```

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};

use crate::NodeId;

/// An active slot migration between two nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Migration {
    /// The slot being migrated.
    pub slot: u16,
    /// Node currently owning the slot.
    pub source: NodeId,
    /// Node receiving the slot.
    pub target: NodeId,
}

/// Errors returned when starting a slot migration fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MigrationError {
    /// Slot is already being migrated out.
    #[error("slot {slot} is already migrating")]
    SlotAlreadyMigrating { slot: u16 },

    /// Slot is already being imported.
    #[error("slot {slot} is already importing")]
    SlotAlreadyImporting { slot: u16 },
}

/// Tracks active slot migrations and in-flight key transfers for a node.
#[derive(Debug, Default)]
pub struct MigrationManager {
    /// Migrations where this node is the source (slot is migrating out).
    outgoing: HashMap<u16, Migration>,
    /// Migrations where this node is the target (slot is importing in).
    incoming: HashMap<u16, Migration>,
    /// Keys currently being copied to another node by `MIGRATE`.
    in_flight: HashSet<Vec<u8>>,
}

impl MigrationManager {
    /// Creates an empty migration manager.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if `slot` is currently migrating out.
    pub fn is_migrating(&self, slot: u16) -> bool {
        self.outgoing.contains_key(&slot)
    }

    /// Returns `true` if `slot` is currently being imported.
    pub fn is_importing(&self, slot: u16) -> bool {
        self.incoming.contains_key(&slot)
    }

    /// Returns the outgoing migration for `slot`, if one is active.
    pub fn get_outgoing(&self, slot: u16) -> Option<&Migration> {
        self.outgoing.get(&slot)
    }

    /// Starts importing `slot` from `source` to `local_id`.
    ///
    /// Idempotent if `slot` is already importing from the same `source` to
    /// `local_id`. Returns an error if `slot` is migrating or importing from a
    /// different peer.
    pub fn start_import(
        &mut self,
        slot: u16,
        source: NodeId,
        local_id: NodeId,
    ) -> Result<&Migration, MigrationError> {
        start_migration(
            &mut self.incoming,
            &self.outgoing,
            Migration {
                slot,
                source,
                target: local_id,
            },
            MigrationError::SlotAlreadyImporting { slot },
            MigrationError::SlotAlreadyMigrating { slot },
        )
    }

    /// Starts migrating `slot` from `local_id` to `target`.
    ///
    /// Idempotent if `slot` is already migrating from `local_id` to the same
    /// `target`. Returns an error if `slot` is importing or migrating to a
    /// different peer.
    pub fn start_migrate(
        &mut self,
        slot: u16,
        local_id: NodeId,
        target: NodeId,
    ) -> Result<&Migration, MigrationError> {
        start_migration(
            &mut self.outgoing,
            &self.incoming,
            Migration {
                slot,
                source: local_id,
                target,
            },
            MigrationError::SlotAlreadyMigrating { slot },
            MigrationError::SlotAlreadyImporting { slot },
        )
    }

    /// Marks `key` as being copied by `MIGRATE`.
    ///
    /// Returns `false` if another `MIGRATE` is already copying `key`.
    pub fn begin_key_transfer(&mut self, key: &[u8]) -> bool {
        if self.in_flight.contains(key) {
            return false;
        }
        self.in_flight.insert(key.to_vec())
    }

    /// Clears the in-flight mark set by [`begin_key_transfer`](Self::begin_key_transfer).
    pub fn end_key_transfer(&mut self, key: &[u8]) {
        self.in_flight.remove(key);
    }

    /// Returns `true` if `MIGRATE` is currently copying `key`.
    pub fn is_key_in_flight(&self, key: &[u8]) -> bool {
        self.in_flight.contains(key)
    }

    /// Completes any active migration for `slot` and returns it.
    pub fn complete_migration(&mut self, slot: u16) -> Option<Migration> {
        self.remove_migration(slot)
    }

    /// Aborts any active migration for `slot` and returns it.
    pub fn abort_migration(&mut self, slot: u16) -> Option<Migration> {
        self.remove_migration(slot)
    }

    fn remove_migration(&mut self, slot: u16) -> Option<Migration> {
        self.outgoing
            .remove(&slot)
            .or_else(|| self.incoming.remove(&slot))
    }
}

fn start_migration<'a>(
    target_map: &'a mut HashMap<u16, Migration>,
    other_map: &HashMap<u16, Migration>,
    migration: Migration,
    occupied_err: MigrationError,
    other_err: MigrationError,
) -> Result<&'a Migration, MigrationError> {
    if other_map.contains_key(&migration.slot) {
        return Err(other_err);
    }
    match target_map.entry(migration.slot) {
        Entry::Occupied(entry) => {
            if *entry.get() == migration {
                Ok(entry.into_mut())
            } else {
                Err(occupied_err)
            }
        }
        Entry::Vacant(entry) => Ok(entry.insert(migration)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_can_be_in_flight_for_one_transfer_at_a_time() {
        let mut manager = MigrationManager::new();
        assert!(manager.begin_key_transfer(b"k"));
        assert!(manager.is_key_in_flight(b"k"));
        assert!(!manager.begin_key_transfer(b"k"));
        assert!(!manager.is_key_in_flight(b"other"));

        manager.end_key_transfer(b"k");
        assert!(!manager.is_key_in_flight(b"k"));
        assert!(manager.begin_key_transfer(b"k"));
    }

    #[test]
    fn start_import_and_complete() {
        let mut manager = MigrationManager::new();
        let source = NodeId::new();
        let local = NodeId::new();

        let m = *manager.start_import(100, source, local).unwrap();
        assert_eq!(
            m,
            Migration {
                slot: 100,
                source,
                target: local,
            }
        );
        assert!(manager.is_importing(100));
        assert!(!manager.is_migrating(100));

        assert_eq!(manager.complete_migration(100), Some(m));
        assert!(!manager.is_importing(100));
    }

    #[test]
    fn start_migrate_and_abort() {
        let mut manager = MigrationManager::new();
        let local = NodeId::new();
        let target = NodeId::new();

        let m = *manager.start_migrate(100, local, target).unwrap();
        assert!(manager.is_migrating(100));
        assert!(!manager.is_importing(100));
        assert_eq!(manager.get_outgoing(100), Some(&m));

        assert_eq!(manager.abort_migration(100), Some(m));
        assert!(!manager.is_migrating(100));
        assert_eq!(manager.get_outgoing(100), None);
    }

    #[test]
    fn conflicting_migrations_are_rejected() {
        let mut manager = MigrationManager::new();
        let local = NodeId::new();

        manager.start_migrate(100, local, NodeId::new()).unwrap();
        assert_eq!(
            manager.start_migrate(100, local, NodeId::new()),
            Err(MigrationError::SlotAlreadyMigrating { slot: 100 })
        );
        assert_eq!(
            manager.start_import(100, NodeId::new(), local),
            Err(MigrationError::SlotAlreadyMigrating { slot: 100 })
        );

        manager.start_import(200, NodeId::new(), local).unwrap();
        assert_eq!(
            manager.start_import(200, NodeId::new(), local),
            Err(MigrationError::SlotAlreadyImporting { slot: 200 })
        );
        assert_eq!(
            manager.start_migrate(200, local, NodeId::new()),
            Err(MigrationError::SlotAlreadyImporting { slot: 200 })
        );
    }

    #[test]
    fn start_import_and_migrate_are_idempotent_for_same_peer() {
        let mut manager = MigrationManager::new();
        let local = NodeId::new();
        let source = NodeId::new();
        let target = NodeId::new();

        let first = *manager.start_import(100, source, local).unwrap();
        let second = *manager.start_import(100, source, local).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            manager.start_import(100, NodeId::new(), local),
            Err(MigrationError::SlotAlreadyImporting { slot: 100 })
        );

        let first = *manager.start_migrate(200, local, target).unwrap();
        let second = *manager.start_migrate(200, local, target).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            manager.start_migrate(200, local, NodeId::new()),
            Err(MigrationError::SlotAlreadyMigrating { slot: 200 })
        );
    }
}
