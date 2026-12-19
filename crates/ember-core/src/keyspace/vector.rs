//! Vector set operations on [`Keyspace`].

use ahash::AHashSet;
use compact_str::CompactString;

use crate::memory;
use crate::time;
use crate::types::vector::{
    SearchResult, VectorError, VectorIndexConfig, VectorSet, VectorSetInfo,
};
use crate::types::Value;

use super::{
    Entry, Keyspace, VAddBatchResult, VAddResult, VectorSearchError, VectorWriteError, WrongType,
};

impl Keyspace {
    /// Adds a vector to a vector set, creating the set if it doesn't exist.
    ///
    /// On first insert, the set's configuration (dim, metric, quantization,
    /// connectivity, expansion_add) is locked. Subsequent inserts must match
    /// the established dimensionality.
    ///
    /// Returns a [`VAddResult`] with the element name, vector, and whether it
    /// was newly added (for AOF recording).
    pub fn vadd(
        &mut self,
        key: &str,
        element: String,
        vector: Vec<f32>,
        config: VectorIndexConfig,
    ) -> Result<VAddResult, VectorWriteError> {
        let existing = match self.live_index(key) {
            None => None,
            Some(idx) => {
                let Some(vs) = self.entries[idx].value.as_vector() else {
                    return Err(VectorWriteError::WrongType);
                };
                Some((idx, vs.dim(), vs.per_element_bytes()))
            }
        };

        // validate dimensions and finiteness before enforcing memory limits
        let dim = vector.len();
        if let Some((_, expected_dim, _)) = existing {
            if dim != expected_dim {
                return Err(VectorWriteError::IndexError(
                    VectorError::DimensionMismatch {
                        expected: expected_dim,
                        got: dim,
                    }
                    .to_string(),
                ));
            }
        } else if dim == 0 {
            return Err(VectorWriteError::IndexError(
                "vector dimension must be non-zero".into(),
            ));
        }
        if vector.iter().any(|v| !v.is_finite()) {
            return Err(VectorWriteError::IndexError(
                VectorError::NonFinite.to_string(),
            ));
        }

        if let Some((idx, _, per_elem)) = existing {
            let estimated_increase = per_elem.saturating_add(element.len());
            let evicted_before = self.evicted_total;
            if !self.enforce_memory_limit(key, estimated_increase) {
                return Err(VectorWriteError::OutOfMemory);
            }
            let idx = if self.evicted_total == evicted_before {
                idx
            } else {
                self.entries
                    .get_index_of(key)
                    .ok_or_else(|| VectorWriteError::IndexError("entry missing".into()))?
            };

            let track_access = self.track_access;
            let entry = &mut self.entries[idx];
            let old_entry_size = entry.entry_size(key);
            let vs = entry
                .value
                .as_vector_mut()
                .ok_or(VectorWriteError::WrongType)?;

            let existed = vs.contains(&element);
            let added = match vs.add(&element, &vector) {
                Ok(added) => added,
                Err(e) => {
                    let removed_existing = existed && !vs.contains(&element);
                    // a failed update removes the old vector; reconcile memory/empty state
                    if entry.value.is_empty_collection() {
                        if let Some((_, removed)) = self.entries.swap_remove_index(idx) {
                            self.untrack_expiry(key, &removed);
                        }
                        self.memory.remove_with_size(old_entry_size);
                        self.remove_version(key);
                    } else {
                        let new_entry_size = entry.entry_size(key);
                        self.memory.adjust(old_entry_size, new_entry_size);
                        if removed_existing {
                            self.bump_version(key);
                        }
                    }
                    if removed_existing {
                        return Err(VectorWriteError::IndexErrorRemoved(e.to_string()));
                    }
                    return Err(VectorWriteError::IndexError(e.to_string()));
                }
            };
            entry.touch(track_access);

            let new_entry_size = entry.entry_size(key);
            self.memory.adjust(old_entry_size, new_entry_size);
            self.bump_version(key);

            return Ok(VAddResult {
                element,
                vector,
                added,
            });
        }

        // new key: reserve memory, then build and populate before inserting
        // so any index error leaves no orphaned empty VectorSet key
        let per_vector = config.per_element_bytes(dim).saturating_add(element.len());
        let estimated_increase = memory::ENTRY_OVERHEAD
            .saturating_add(key.len())
            .saturating_add(VectorSet::BASE_OVERHEAD)
            .saturating_add(per_vector);
        if !self.enforce_memory_limit(key, estimated_increase) {
            return Err(VectorWriteError::OutOfMemory);
        }

        let mut vs =
            VectorSet::new(dim, config).map_err(|e| VectorWriteError::IndexError(e.to_string()))?;
        let added = vs
            .add(&element, &vector)
            .map_err(|e| VectorWriteError::IndexError(e.to_string()))?;

        let value = Value::Vector(Box::new(vs));
        let actual_size = memory::entry_size(key, &value);
        if actual_size > estimated_increase && !self.enforce_memory_limit(key, actual_size) {
            return Err(VectorWriteError::OutOfMemory);
        }
        self.memory.add(key, &value);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(value, time::NO_EXPIRY, self.track_access),
        );
        self.bump_version(key);

        Ok(VAddResult {
            element,
            vector,
            added,
        })
    }

    /// Adds multiple vectors to a vector set in a single operation.
    ///
    /// All vectors are validated upfront (dimension, NaN and infinity)
    /// before any is inserted. An element named more than once takes its
    /// last vector. If some vectors fail to go into the index, the others
    /// stay, and the result lists what was applied and which existing
    /// elements were lost, so the AOF and replicas can follow.
    pub fn vadd_batch(
        &mut self,
        key: &str,
        entries: Vec<(String, Vec<f32>)>,
        config: VectorIndexConfig,
    ) -> Result<VAddBatchResult, VectorWriteError> {
        let entries = last_of_each(entries);
        if entries.is_empty() {
            return Ok(VAddBatchResult::default());
        }

        let existing = match self.live_index(key) {
            None => None,
            Some(idx) => {
                let Some(vs) = self.entries[idx].value.as_vector() else {
                    return Err(VectorWriteError::WrongType);
                };
                Some((idx, vs.dim(), vs.per_element_bytes()))
            }
        };

        // validate all vectors upfront — reject entire batch on dim mismatch or NaN/inf
        let dim = existing.map_or(entries[0].1.len(), |(_, d, _)| d);
        if dim == 0 {
            return Err(VectorWriteError::IndexError(
                "vector dimension must be non-zero".into(),
            ));
        }
        for (elem, vec) in &entries {
            if vec.len() != dim {
                return Err(VectorWriteError::IndexError(format!(
                    "dimension mismatch: expected {dim}, element '{elem}' has {}",
                    vec.len()
                )));
            }
            if vec.iter().any(|v| !v.is_finite()) {
                return Err(VectorWriteError::IndexError(format!(
                    "element '{elem}' contains NaN or infinity"
                )));
            }
        }

        let per_vector = existing.map_or_else(|| config.per_element_bytes(dim), |(_, _, c)| c);
        let total_elem_names: usize = entries.iter().map(|(e, _)| e.len()).sum();
        let vectors_cost = entries
            .len()
            .saturating_mul(per_vector)
            .saturating_add(total_elem_names);
        let estimated_increase = if existing.is_some() {
            vectors_cost
        } else {
            memory::ENTRY_OVERHEAD
                .saturating_add(key.len())
                .saturating_add(VectorSet::BASE_OVERHEAD)
                .saturating_add(vectors_cost)
        };
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, estimated_increase) {
            return Err(VectorWriteError::OutOfMemory);
        }

        let (batch, existed) = if let Some((idx, _, _)) = existing {
            let idx = if self.evicted_total == evicted_before {
                idx
            } else {
                self.entries
                    .get_index_of(key)
                    .ok_or_else(|| VectorWriteError::IndexError("entry missing".into()))?
            };

            let track_access = self.track_access;
            let entry = &mut self.entries[idx];
            let old_entry_size = entry.entry_size(key);
            let vs = entry
                .value
                .as_vector_mut()
                .ok_or(VectorWriteError::WrongType)?;
            // updates that fail lose their old vector, so note which elements existed before
            let existed: Vec<bool> = entries.iter().map(|(e, _)| vs.contains(e)).collect();
            let batch = vs
                .add_batch_parallel(&entries)
                .map_err(|e| VectorWriteError::IndexError(e.to_string()))?;
            entry.touch(track_access);

            if entry.value.is_empty_collection() {
                if let Some((_, removed)) = self.entries.swap_remove_index(idx) {
                    self.untrack_expiry(key, &removed);
                }
                self.memory.remove_with_size(old_entry_size);
                self.remove_version(key);
            } else {
                let new_entry_size = entry.entry_size(key);
                self.memory.adjust(old_entry_size, new_entry_size);
                self.bump_version(key);
            }
            (batch, existed)
        } else {
            // construct and populate before inserting so failure leaves no empty key
            let mut vs = VectorSet::with_capacity(dim, config, entries.len())
                .map_err(|e| VectorWriteError::IndexError(e.to_string()))?;
            let batch = vs
                .add_batch_parallel(&entries)
                .map_err(|e| VectorWriteError::IndexError(e.to_string()))?;
            if !vs.is_empty() {
                let value = Value::Vector(Box::new(vs));
                let actual_size = memory::entry_size(key, &value);
                if actual_size > estimated_increase && !self.enforce_memory_limit(key, actual_size)
                {
                    return Err(VectorWriteError::OutOfMemory);
                }
                self.memory.add(key, &value);
                self.entries.insert(
                    CompactString::from(key),
                    Entry::new_tracked(value, time::NO_EXPIRY, self.track_access),
                );
                self.bump_version(key);
            }
            (batch, vec![false; entries.len()])
        };

        let failed: AHashSet<&str> = batch.failed.iter().map(String::as_str).collect();
        let mut result = VAddBatchResult {
            added_count: batch.added_count,
            error: batch.error.map(|e| e.to_string()),
            ..VAddBatchResult::default()
        };
        for ((element, vector), existed) in entries.into_iter().zip(existed) {
            if !failed.contains(element.as_str()) {
                result.applied.push((element, vector));
            } else if existed {
                result.removed.push(element);
            }
        }
        Ok(result)
    }

    /// Searches for the k nearest neighbors in a vector set.
    pub fn vsim(
        &mut self,
        key: &str,
        query: &[f32],
        count: usize,
        ef_search: usize,
    ) -> Result<Vec<SearchResult>, VectorSearchError> {
        let Some(idx) = self.live_index(key) else {
            return Ok(Vec::new());
        };
        let entry = &mut self.entries[idx];
        let Some(vs) = entry.value.as_vector_mut() else {
            return Err(VectorSearchError::WrongType);
        };
        let res = vs.search(query, count, ef_search);
        entry.touch(self.track_access);
        res.map_err(|e| VectorSearchError::IndexError(e.to_string()))
    }

    /// Removes an element from a vector set. Returns `true` if the element
    /// existed. Deletes the key if the set becomes empty.
    pub fn vrem(&mut self, key: &str, element: &str) -> Result<bool, WrongType> {
        let removed = self.edit(key, Value::as_vector_mut, |vs| {
            let removed = vs.remove(element);
            (removed, removed)
        })?;
        Ok(removed.unwrap_or(false))
    }

    /// Retrieves the stored vector for an element.
    pub fn vget(&mut self, key: &str, element: &str) -> Result<Option<Vec<f32>>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_vector, |vs| vs.get(element))?
            .flatten())
    }

    /// Returns the number of elements in a vector set.
    pub fn vcard(&mut self, key: &str) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_vector, VectorSet::len)?
            .unwrap_or(0))
    }

    /// Returns the dimensionality of a vector set, or 0 if the key doesn't exist.
    pub fn vdim(&mut self, key: &str) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_vector, VectorSet::dim)?
            .unwrap_or(0))
    }

    /// Returns metadata about a vector set.
    pub fn vinfo(&mut self, key: &str) -> Result<Option<VectorSetInfo>, WrongType> {
        self.read_typed(key, Value::as_vector, VectorSet::info)
    }
}

/// Keeps the last vector given for each element, in the order the
/// elements last appear.
fn last_of_each(entries: Vec<(String, Vec<f32>)>) -> Vec<(String, Vec<f32>)> {
    let mut seen: AHashSet<String> = AHashSet::with_capacity(entries.len());
    let mut kept: Vec<_> = entries
        .into_iter()
        .rev()
        .filter(|(element, _)| seen.insert(element.clone()))
        .collect();
    kept.reverse();
    kept
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyspace::SetCondition;
    use crate::types::vector::{DistanceMetric, QuantizationType};
    use bytes::Bytes;

    fn default_config() -> VectorIndexConfig {
        VectorIndexConfig {
            metric: DistanceMetric::Cosine,
            quantization: QuantizationType::F32,
            connectivity: 16,
            expansion_add: 64,
        }
    }

    fn add(
        ks: &mut Keyspace,
        entries: &[(&str, &[f32])],
    ) -> Result<VAddBatchResult, VectorWriteError> {
        let entries = entries
            .iter()
            .map(|(e, v)| (e.to_string(), v.to_vec()))
            .collect();
        ks.vadd_batch("v", entries, default_config())
    }

    fn set_len(ks: &Keyspace) -> usize {
        match &ks.entries.get("v").unwrap().value {
            Value::Vector(vs) => vs.len(),
            _ => unreachable!(),
        }
    }

    #[test]
    fn a_batch_must_match_the_dimension_of_an_existing_set() {
        let mut ks = Keyspace::new();
        add(&mut ks, &[("a", &[1.0, 2.0])]).unwrap();
        let result = add(&mut ks, &[("b", &[1.0, 2.0, 3.0])]);
        assert!(matches!(result, Err(VectorWriteError::IndexError(_))));
        assert_eq!(set_len(&ks), 1);
    }

    #[test]
    fn an_element_named_twice_in_a_batch_takes_its_last_vector() {
        let mut ks = Keyspace::new();
        let result = add(
            &mut ks,
            &[("a", &[1.0, 0.0]), ("b", &[0.0, 1.0]), ("a", &[2.0, 2.0])],
        )
        .unwrap();
        assert_eq!(result.added_count, 2);
        assert!(result.error.is_none());
        assert_eq!(
            result.applied,
            [
                ("b".to_owned(), vec![0.0, 1.0]),
                ("a".to_owned(), vec![2.0, 2.0])
            ]
        );
        assert_eq!(set_len(&ks), 2);
    }

    #[test]
    fn vsim_returns_index_error_not_wrongtype_on_dimension_mismatch() {
        let mut ks = Keyspace::new();
        ks.vadd("v", "a".into(), vec![1.0, 0.0, 0.0], default_config())
            .unwrap();

        // wrong dimension returns IndexError, not WrongType
        let err = ks.vsim("v", &[1.0, 0.0], 5, 16).unwrap_err();
        assert!(matches!(err, VectorSearchError::IndexError(_)));

        // non-finite query also returns IndexError
        let err = ks.vsim("v", &[f32::NAN, 0.0, 0.0], 5, 16).unwrap_err();
        assert!(matches!(err, VectorSearchError::IndexError(_)));

        // actual wrong type returns WrongType
        ks.set("s".into(), Bytes::from("str"), None, SetCondition::Always);
        assert_eq!(
            ks.vsim("s", &[1.0, 0.0, 0.0], 5, 16).unwrap_err(),
            VectorSearchError::WrongType
        );
    }

    #[test]
    fn failed_vadd_leaves_no_orphan_key() {
        let mut ks = Keyspace::new();
        let err = ks
            .vadd("v", "bad".into(), vec![f32::NAN, 1.0], default_config())
            .unwrap_err();
        assert!(matches!(err, VectorWriteError::IndexError(_)));
        assert!(!ks.exists("v"));
        assert_eq!(ks.len(), 0);
        assert_eq!(ks.stats().used_bytes, 0);
    }

    #[test]
    fn vrem_auto_deletes_empty_vector_set() {
        let mut ks = Keyspace::new();
        ks.vadd("v", "only".into(), vec![1.0, 0.0], default_config())
            .unwrap();
        assert_eq!(ks.vrem("v", "only"), Ok(true));
        assert!(!ks.exists("v"));
        assert_eq!(ks.len(), 0);
        assert_eq!(ks.stats().used_bytes, 0);
    }
}
