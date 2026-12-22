//! HNSW-backed vector sets for similarity search.
//!
//! Each vector set owns a usearch `Index` with fixed dimensionality and
//! distance metric. Elements are named strings mapped to dense float vectors,
//! analogous to how sorted set members have scores.

use std::fmt;
use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use usearch::{Index, IndexOptions, MetricKind, ScalarKind};

/// Distance metric for vector comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistanceMetric {
    Cosine,
    L2,
    InnerProduct,
}

impl DistanceMetric {
    fn to_metric_kind(self) -> MetricKind {
        match self {
            DistanceMetric::Cosine => MetricKind::Cos,
            DistanceMetric::L2 => MetricKind::L2sq,
            DistanceMetric::InnerProduct => MetricKind::IP,
        }
    }

    /// Returns the string name used in VINFO output and protocol parsing.
    pub fn as_str(self) -> &'static str {
        match self {
            DistanceMetric::Cosine => "cosine",
            DistanceMetric::L2 => "l2",
            DistanceMetric::InnerProduct => "ip",
        }
    }
}

impl fmt::Display for DistanceMetric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<DistanceMetric> for u8 {
    fn from(m: DistanceMetric) -> u8 {
        match m {
            DistanceMetric::Cosine => 0,
            DistanceMetric::L2 => 1,
            DistanceMetric::InnerProduct => 2,
        }
    }
}

impl DistanceMetric {
    /// Converts a wire-format byte to a distance metric.
    /// Defaults to `Cosine` for unknown values (forward compatibility).
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => DistanceMetric::L2,
            2 => DistanceMetric::InnerProduct,
            _ => DistanceMetric::Cosine,
        }
    }
}

/// Quantization type for stored vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuantizationType {
    F32,
    F16,
    I8,
}

impl QuantizationType {
    fn to_scalar_kind(self) -> ScalarKind {
        match self {
            QuantizationType::F32 => ScalarKind::F32,
            QuantizationType::F16 => ScalarKind::F16,
            QuantizationType::I8 => ScalarKind::I8,
        }
    }

    /// Bytes per element for this quantization level.
    pub fn bytes_per_element(self) -> usize {
        match self {
            QuantizationType::F32 => 4,
            QuantizationType::F16 => 2,
            QuantizationType::I8 => 1,
        }
    }

    /// Returns the string name used in VINFO output and protocol parsing.
    pub fn as_str(self) -> &'static str {
        match self {
            QuantizationType::F32 => "f32",
            QuantizationType::F16 => "f16",
            QuantizationType::I8 => "i8",
        }
    }
}

impl fmt::Display for QuantizationType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<QuantizationType> for u8 {
    fn from(q: QuantizationType) -> u8 {
        match q {
            QuantizationType::F32 => 0,
            QuantizationType::F16 => 1,
            QuantizationType::I8 => 2,
        }
    }
}

impl QuantizationType {
    /// Converts a wire-format byte to a quantization type.
    /// Defaults to `F32` for unknown values (forward compatibility).
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => QuantizationType::F16,
            2 => QuantizationType::I8,
            _ => QuantizationType::F32,
        }
    }
}

/// Configuration parameters for creating a [`VectorSet`] HNSW index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorIndexConfig {
    pub metric: DistanceMetric,
    pub quantization: QuantizationType,
    pub connectivity: usize,
    pub expansion_add: usize,
}

impl VectorIndexConfig {
    /// Bytes per graph edge stored by usearch HNSW.
    const GRAPH_EDGE_BYTES: usize = 16;

    /// Constructs a config from wire-format / persistence numeric fields.
    #[inline]
    pub fn from_raw(metric: u8, quantization: u8, connectivity: u32, expansion_add: u32) -> Self {
        Self {
            metric: DistanceMetric::from_u8(metric),
            quantization: QuantizationType::from_u8(quantization),
            connectivity: connectivity as usize,
            expansion_add: expansion_add as usize,
        }
    }

    /// Returns a copy with `connectivity == 0` normalized to
    /// [`VectorSet::DEFAULT_CONNECTIVITY`] (matching usearch's default).
    #[inline]
    pub fn normalized(mut self) -> Self {
        if self.connectivity == 0 {
            self.connectivity = VectorSet::DEFAULT_CONNECTIVITY;
        }
        self
    }

    /// Estimated per-element byte cost (vector storage + HNSW graph edges +
    /// element/name map overhead), excluding the variable-length element name.
    #[inline]
    pub fn per_element_bytes(self, dim: usize) -> usize {
        let cfg = self.normalized();
        dim.saturating_mul(cfg.quantization.bytes_per_element())
            .saturating_add(cfg.connectivity.saturating_mul(Self::GRAPH_EDGE_BYTES))
            .saturating_add(VectorSet::PER_ELEMENT_MAP_OVERHEAD)
    }
}

/// Metadata about a vector set, returned by VINFO.
#[derive(Debug, Clone)]
pub struct VectorSetInfo {
    pub dim: usize,
    pub count: usize,
    pub metric: DistanceMetric,
    pub quantization: QuantizationType,
    pub connectivity: usize,
    pub expansion_add: usize,
}

/// A single search result: element name + distance.
#[derive(Debug, Clone)]
pub struct SearchResult {
    pub element: String,
    pub distance: f32,
}

/// Result of a batch insert operation.
#[derive(Debug)]
pub struct BatchResult {
    /// Number of genuinely new elements added (not updates).
    pub added_count: usize,
    /// Elements of the batch that couldn't be added. None of them is in the
    /// set afterwards: an update that failed lost its old vector too.
    pub failed: Vec<String>,
    /// If the batch was partially applied, the first error encountered.
    pub error: Option<VectorError>,
}

/// Error type for vector operations.
#[derive(Debug, thiserror::Error)]
pub enum VectorError {
    #[error("dimension mismatch: index has {expected}, got {got}")]
    DimensionMismatch { expected: usize, got: usize },

    #[error("vector contains non-finite value (NaN or infinity)")]
    NonFinite,

    #[error("usearch error: {0}")]
    Index(String),
}

/// A set of named vectors backed by a usearch HNSW index.
///
/// Each element is a string name mapped to a dense f32 vector. The index
/// is configured on first insert and its parameters (dim, metric, quant,
/// connectivity) are immutable after that.
///
/// Analogous to Redis sorted sets where members have scores, here elements
/// have vectors.
pub struct VectorSet {
    index: Index,
    /// element name → usearch key (name shared with `names` via `Arc<str>`)
    elements: AHashMap<Arc<str>, u64>,
    /// usearch key → element name (for translating search results)
    names: AHashMap<u64, Arc<str>>,
    /// monotonic key counter for usearch
    next_key: u64,
    /// vector dimensionality, locked after first insert
    dim: usize,
    /// index configuration (metric, quantization, connectivity, expansion_add)
    config: VectorIndexConfig,
    /// Cached sum of element name string lengths for O(1) memory_usage().
    data_bytes: usize,
}

impl VectorSet {
    /// Default HNSW connectivity (`M`) used when `connectivity == 0`, matching
    /// usearch's internal default.
    pub const DEFAULT_CONNECTIVITY: usize = 16;

    /// Creates a new vector set with the given dimensionality and index config.
    ///
    /// `dim` is the fixed dimensionality for all vectors in this set.
    /// Reserves capacity for a single initial vector to avoid eager
    /// over-allocation on small sets.
    pub fn new(dim: usize, config: VectorIndexConfig) -> Result<Self, VectorError> {
        Self::with_capacity(dim, config, 1)
    }

    /// Creates a new vector set reserving `initial_cap.max(1)` slots in the
    /// underlying HNSW index upfront.
    pub fn with_capacity(
        dim: usize,
        config: VectorIndexConfig,
        initial_cap: usize,
    ) -> Result<Self, VectorError> {
        let config = config.normalized();
        let options = IndexOptions {
            dimensions: dim,
            metric: config.metric.to_metric_kind(),
            quantization: config.quantization.to_scalar_kind(),
            connectivity: config.connectivity,
            expansion_add: config.expansion_add,
            expansion_search: 0, // use default at search time
            multi: false,
        };

        let index = Index::new(&options).map_err(|e| VectorError::Index(e.to_string()))?;
        index
            .reserve(initial_cap.max(1))
            .map_err(|e| VectorError::Index(e.to_string()))?;

        Ok(Self {
            index,
            elements: AHashMap::new(),
            names: AHashMap::new(),
            next_key: 0,
            dim,
            config,
            data_bytes: 0,
        })
    }

    /// Ensures capacity for at least `additional` more elements without
    /// reallocating. Useful before batch inserts to avoid incremental
    /// index resizes.
    pub fn reserve(&mut self, additional: usize) -> Result<(), VectorError> {
        let needed = self.index.size().saturating_add(additional);
        if needed > self.index.capacity() {
            self.index
                .reserve(needed)
                .map_err(|e| VectorError::Index(e.to_string()))?;
        }
        Ok(())
    }

    /// Adds or replaces a vector for the given element name.
    ///
    /// Returns `true` if a new element was added, `false` if an existing
    /// element was updated. Rejects vectors containing NaN or infinity.
    pub fn add(&mut self, element: &str, vector: &[f32]) -> Result<bool, VectorError> {
        if vector.len() != self.dim {
            return Err(VectorError::DimensionMismatch {
                expected: self.dim,
                got: vector.len(),
            });
        }

        if vector.iter().any(|v| !v.is_finite()) {
            return Err(VectorError::NonFinite);
        }

        self.add_inner(element, vector)
    }

    /// Adds or replaces a vector that has already been validated (dim + finite check).
    ///
    /// Use this when the caller has already verified the vector is well-formed
    /// (e.g. vadd_batch validates all vectors upfront). Skips redundant checks
    /// for better batch insert throughput.
    pub fn add_pre_validated(
        &mut self,
        element: &str,
        vector: &[f32],
    ) -> Result<bool, VectorError> {
        self.add_inner(element, vector)
    }

    /// Core insert logic shared by `add()` and `add_pre_validated()`.
    ///
    /// Only allocates an `Arc<str>` when the element is genuinely new.
    fn add_inner(&mut self, element: &str, vector: &[f32]) -> Result<bool, VectorError> {
        // ensure capacity (double when full, amortized O(1))
        if self.index.size() >= self.index.capacity() {
            let new_cap = self.index.capacity().saturating_mul(2).max(2);
            self.index
                .reserve(new_cap)
                .map_err(|e| VectorError::Index(e.to_string()))?;
        }

        let is_new = if let Some(&existing_key) = self.elements.get(element) {
            // remove old vector, then re-insert with same key. if that
            // fails the old vector is gone, so the element goes too
            let _ = self.index.remove(existing_key);
            if let Err(e) = self.index.add(existing_key, vector) {
                self.remove(element);
                return Err(VectorError::Index(e.to_string()));
            }
            false
        } else {
            let key = self.next_key;
            self.next_key = self.next_key.wrapping_add(1);
            self.index
                .add(key, vector)
                .map_err(|e| VectorError::Index(e.to_string()))?;
            self.data_bytes += element.len();
            let name: Arc<str> = Arc::from(element);
            self.elements.insert(Arc::clone(&name), key);
            self.names.insert(key, name);
            true
        };

        Ok(is_new)
    }

    /// Batch insert with parallel HNSW construction.
    ///
    /// Splits the work into three phases:
    /// 1. **Sequential**: assign usearch keys, update element↔key maps, handle updates
    /// 2. **Parallel**: `std::thread::scope` partitions `(key, &[f32])` pairs across
    ///    threads, each calling `index.add()` concurrently (usearch `Index` is thread-safe)
    /// 3. **Sequential**: count the new elements, and remove the elements
    ///    whose vectors failed to go in, listing them in [`BatchResult::failed`]
    ///
    /// Only parallelizes when batch_size >= 256 and available_parallelism >= 2.
    /// Below threshold, falls back to sequential loop.
    ///
    /// All entries must be pre-validated (dim + finite check) by the caller,
    /// and each element may appear only once.
    pub fn add_batch_parallel(
        &mut self,
        entries: &[(String, Vec<f32>)],
    ) -> Result<BatchResult, VectorError> {
        let mut result = BatchResult {
            added_count: 0,
            failed: Vec::new(),
            error: None,
        };
        if entries.is_empty() {
            return Ok(result);
        }

        // ensure capacity for entire batch upfront
        self.reserve(entries.len())?;

        let parallelism = std::thread::available_parallelism()
            .map(|p| p.get())
            .unwrap_or(1);
        let use_parallel = entries.len() >= 256 && parallelism >= 2;

        if !use_parallel {
            // sequential fallback. a failed add leaves its element out
            for (element, vector) in entries {
                match self.add_pre_validated(element, vector) {
                    Ok(true) => result.added_count += 1,
                    Ok(false) => {}
                    Err(e) => {
                        result.failed.push(element.clone());
                        result.error.get_or_insert(e);
                    }
                }
            }
            return Ok(result);
        }

        // --- phase 1: sequential map updates + key assignment ---
        // collect (usearch_key, &[f32], is_new) for the parallel index phase
        let mut index_jobs: Vec<(u64, &[f32], bool)> = Vec::with_capacity(entries.len());

        for (element, vector) in entries {
            if let Some(&existing_key) = self.elements.get(element.as_str()) {
                // update: remove old vector, reuse key
                let _ = self.index.remove(existing_key);
                index_jobs.push((existing_key, vector.as_slice(), false));
            } else {
                // new element: assign key, update maps
                let key = self.next_key;
                self.next_key = self.next_key.wrapping_add(1);
                self.data_bytes += element.len();
                let name: Arc<str> = Arc::from(element.as_str());
                self.elements.insert(Arc::clone(&name), key);
                self.names.insert(key, name);
                index_jobs.push((key, vector.as_slice(), true));
            }
        }

        // --- phase 2: parallel HNSW construction ---
        // each thread returns the jobs it couldn't add and the first error
        let thread_count = (entries.len() / 128).min(parallelism).clamp(1, 8);
        let chunk_size = index_jobs.len().div_ceil(thread_count);
        let index_ref = &self.index;

        let outcomes: Vec<(Vec<u64>, Option<String>)> = std::thread::scope(|s| {
            let handles: Vec<_> = index_jobs
                .chunks(chunk_size)
                .map(|chunk| {
                    s.spawn(move || {
                        let mut failed = Vec::new();
                        let mut first_error = None;
                        for &(key, vector, _) in chunk {
                            if let Err(e) = index_ref.add(key, vector) {
                                failed.push(key);
                                first_error.get_or_insert(e.to_string());
                            }
                        }
                        (failed, first_error)
                    })
                })
                .collect();

            handles
                .into_iter()
                .zip(index_jobs.chunks(chunk_size))
                .map(|(h, chunk)| {
                    h.join().unwrap_or_else(|_| {
                        let keys = chunk.iter().map(|&(key, _, _)| key).collect();
                        (keys, Some("thread panicked".into()))
                    })
                })
                .collect()
        });

        // --- phase 3: drop the elements whose vectors didn't make it in ---
        let mut failed_keys = AHashSet::new();
        for (keys, error) in outcomes {
            failed_keys.extend(keys);
            if let Some(msg) = error {
                result.error.get_or_insert(VectorError::Index(msg));
            }
        }
        for &(key, _, is_new) in &index_jobs {
            if !failed_keys.contains(&key) {
                result.added_count += usize::from(is_new);
            } else if let Some(name) = self.names.get(&key).cloned() {
                self.remove(&name);
                result.failed.push(name.to_string());
            }
        }
        Ok(result)
    }

    /// Removes an element from the vector set.
    ///
    /// Returns `true` if the element existed and was removed.
    pub fn remove(&mut self, element: &str) -> bool {
        if let Some(key) = self.elements.remove(element) {
            self.data_bytes = self.data_bytes.saturating_sub(element.len());
            self.names.remove(&key);
            // usearch remove marks the entry as deleted (lazy tombstone).
            // the space is reclaimed on subsequent adds.
            let _ = self.index.remove(key);
            let len = self.elements.len();
            if self.elements.capacity() > 64 && len * 4 < self.elements.capacity() {
                self.elements.shrink_to(len.max(16));
            }
            if self.names.capacity() > 64 && len * 4 < self.names.capacity() {
                self.names.shrink_to(len.max(16));
            }
            true
        } else {
            false
        }
    }

    /// Default search beam width. Used when the caller doesn't specify one.
    const DEFAULT_EF_SEARCH: usize = 64;

    /// Searches for the k nearest neighbors of the given query vector.
    ///
    /// `ef_search` controls the search beam width (higher = more accurate,
    /// slower). Pass 0 to use the default (64).
    ///
    /// Takes `&mut self` because usearch's `change_expansion_search` mutates
    /// the underlying C++ index state without internal synchronization.
    pub fn search(
        &mut self,
        query: &[f32],
        count: usize,
        ef_search: usize,
    ) -> Result<Vec<SearchResult>, VectorError> {
        if query.len() != self.dim {
            return Err(VectorError::DimensionMismatch {
                expected: self.dim,
                got: query.len(),
            });
        }

        if query.iter().any(|v| !v.is_finite()) {
            return Err(VectorError::NonFinite);
        }

        if self.elements.is_empty() {
            return Ok(Vec::new());
        }

        // always set expansion_search explicitly so a previous call's value
        // doesn't leak into this search
        let ef = if ef_search > 0 {
            ef_search
        } else {
            Self::DEFAULT_EF_SEARCH
        };
        self.index.change_expansion_search(ef);

        let matches = self
            .index
            .search(query, count)
            .map_err(|e| VectorError::Index(e.to_string()))?;

        // usearch should always return matching key/distance counts, but
        // guard against library bugs by using the shorter length
        let result_count = matches.keys.len().min(matches.distances.len());
        let mut results = Vec::with_capacity(result_count);
        for (key, distance) in matches.keys.iter().zip(matches.distances.iter()) {
            if let Some(name) = self.names.get(key) {
                results.push(SearchResult {
                    element: name.to_string(),
                    distance: *distance,
                });
            }
        }

        Ok(results)
    }

    /// Retrieves the stored vector for an element.
    ///
    /// Returns `None` if the element doesn't exist.
    pub fn get(&self, element: &str) -> Option<Vec<f32>> {
        let &key = self.elements.get(element)?;
        let mut buffer = vec![0.0f32; self.dim];
        match self.index.get(key, &mut buffer) {
            Ok(found) if found > 0 => Some(buffer),
            _ => None,
        }
    }

    /// Whether `element` is in the set.
    #[inline]
    pub fn contains(&self, element: &str) -> bool {
        self.elements.contains_key(element)
    }

    /// Returns the number of elements in the vector set.
    #[inline]
    pub fn len(&self) -> usize {
        self.elements.len()
    }

    /// Returns `true` if the vector set has no elements.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.elements.is_empty()
    }

    /// Returns the dimensionality of vectors in this set.
    #[inline]
    pub fn dim(&self) -> usize {
        self.dim
    }

    /// Returns the distance metric.
    #[inline]
    pub fn metric(&self) -> DistanceMetric {
        self.config.metric
    }

    /// Returns the quantization type.
    #[inline]
    pub fn quantization(&self) -> QuantizationType {
        self.config.quantization
    }

    /// Returns metadata about this vector set.
    pub fn info(&self) -> VectorSetInfo {
        VectorSetInfo {
            dim: self.dim,
            count: self.elements.len(),
            metric: self.config.metric,
            quantization: self.config.quantization,
            connectivity: self.config.connectivity,
            expansion_add: self.config.expansion_add,
        }
    }

    /// Returns an iterator over all element names.
    ///
    /// Used for snapshot serialization; the caller retrieves each vector
    /// via `get()`.
    pub fn elements(&self) -> impl Iterator<Item = &str> {
        self.elements.keys().map(AsRef::as_ref)
    }

    /// Returns the HNSW connectivity parameter.
    #[inline]
    pub fn connectivity(&self) -> usize {
        self.config.connectivity
    }

    /// Returns the HNSW construction beam width.
    #[inline]
    pub fn expansion_add(&self) -> usize {
        self.config.expansion_add
    }

    /// Estimates memory usage in bytes.
    ///
    /// O(1): combines actual native usearch index memory (covering reserved
    /// slots, graph links, and lazy `VREM` tombstones) with Rust map overhead
    /// and cached `data_bytes`.
    #[inline]
    pub fn memory_usage(&self) -> usize {
        let map_bytes = self
            .elements
            .len()
            .saturating_mul(Self::PER_ELEMENT_MAP_OVERHEAD);
        Self::BASE_OVERHEAD
            .saturating_add(self.index.memory_usage())
            .saturating_add(map_bytes)
            .saturating_add(self.data_bytes)
    }

    /// Returns the estimated per-element byte cost (vector storage + graph
    /// edges + hashmap overhead). Does NOT include the variable-length element
    /// name; add that separately for incremental tracking.
    #[inline]
    pub fn per_element_bytes(&self) -> usize {
        self.config.per_element_bytes(self.dim)
    }

    /// Base overhead of an empty VectorSet (usearch index shell + two HashMaps).
    pub const BASE_OVERHEAD: usize = 128;

    /// Per-element overhead for both hashmaps (`Arc<str>` + map entries).
    const PER_ELEMENT_MAP_OVERHEAD: usize = 80;
}

impl fmt::Debug for VectorSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VectorSet")
            .field("dim", &self.dim)
            .field("count", &self.elements.len())
            .field("metric", &self.config.metric)
            .field("quantization", &self.config.quantization)
            .finish()
    }
}

impl VectorSet {
    /// Fallible clone that rebuilds the HNSW index from scratch.
    ///
    /// Usearch's `Index` does not implement `Clone`, so we create a new index
    /// with the same configuration and re-insert every stored vector. Returns
    /// an error if the index cannot be allocated or populated.
    pub fn try_clone(&self) -> Result<Self, VectorError> {
        let mut new = Self::with_capacity(self.dim, self.config, self.elements.len())?;

        let mut buffer = vec![0.0f32; self.dim];
        for (name, &key) in &self.elements {
            if matches!(self.index.get(key, &mut buffer), Ok(n) if n > 0) {
                new.add_pre_validated(name, &buffer)?;
            }
        }

        Ok(new)
    }
}

impl PartialEq for VectorSet {
    fn eq(&self, other: &Self) -> bool {
        if self.dim != other.dim
            || self.config.metric != other.config.metric
            || self.config.quantization != other.config.quantization
            || self.elements.len() != other.elements.len()
        {
            return false;
        }

        let mut buf_a = vec![0.0f32; self.dim];
        let mut buf_b = vec![0.0f32; self.dim];
        for (name, &key) in &self.elements {
            let Some(&other_key) = other.elements.get(name) else {
                return false;
            };
            let found_a = matches!(self.index.get(key, &mut buf_a), Ok(n) if n > 0);
            let found_b = matches!(other.index.get(other_key, &mut buf_b), Ok(n) if n > 0);
            if found_a != found_b || (found_a && buf_a != buf_b) {
                return false;
            }
        }

        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> VectorIndexConfig {
        VectorIndexConfig {
            metric: DistanceMetric::Cosine,
            quantization: QuantizationType::F32,
            connectivity: 16,
            expansion_add: 64,
        }
    }

    fn make_set(dim: usize) -> VectorSet {
        VectorSet::new(dim, default_config()).unwrap()
    }

    #[test]
    fn add_and_get() {
        let mut vs = make_set(3);
        let added = vs.add("a", &[1.0, 0.0, 0.0]).unwrap();
        assert!(added);
        assert_eq!(vs.len(), 1);

        let vec = vs.get("a").unwrap();
        assert_eq!(vec, vec![1.0, 0.0, 0.0]);
    }

    #[test]
    fn add_update_existing() {
        let mut vs = make_set(3);
        vs.add("a", &[1.0, 0.0, 0.0]).unwrap();

        let added = vs.add("a", &[0.0, 1.0, 0.0]).unwrap();
        assert!(!added); // update, not new
        assert_eq!(vs.len(), 1);

        let vec = vs.get("a").unwrap();
        assert_eq!(vec, vec![0.0, 1.0, 0.0]);
    }

    #[test]
    fn dimension_mismatch() {
        let mut vs = make_set(3);
        let err = vs.add("a", &[1.0, 0.0]).unwrap_err();
        assert!(matches!(
            err,
            VectorError::DimensionMismatch {
                expected: 3,
                got: 2
            }
        ));
    }

    #[test]
    fn remove_element() {
        let mut vs = make_set(3);
        vs.add("a", &[1.0, 0.0, 0.0]).unwrap();

        assert!(vs.remove("a"));
        assert_eq!(vs.len(), 0);
        assert!(vs.get("a").is_none());
        assert!(!vs.remove("a")); // already gone
    }

    #[test]
    fn search_basic() {
        let mut vs = make_set(3);
        vs.add("x-axis", &[1.0, 0.0, 0.0]).unwrap();
        vs.add("y-axis", &[0.0, 1.0, 0.0]).unwrap();
        vs.add("z-axis", &[0.0, 0.0, 1.0]).unwrap();

        // searching near x-axis should return x-axis first
        let results = vs.search(&[0.9, 0.1, 0.0], 2, 0).unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].element, "x-axis");
    }

    #[test]
    fn search_empty_set() {
        let mut vs = make_set(3);
        let results = vs.search(&[1.0, 0.0, 0.0], 5, 0).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn search_dimension_mismatch() {
        let mut vs = make_set(3);
        let err = vs.search(&[1.0, 0.0], 5, 0).unwrap_err();
        assert!(matches!(err, VectorError::DimensionMismatch { .. }));
    }

    #[test]
    fn get_nonexistent() {
        let vs = make_set(3);
        assert!(vs.get("nope").is_none());
    }

    #[test]
    fn info() {
        let vs = make_set(4);
        let info = vs.info();
        assert_eq!(info.dim, 4);
        assert_eq!(info.count, 0);
        assert_eq!(info.metric, DistanceMetric::Cosine);
        assert_eq!(info.quantization, QuantizationType::F32);
        assert_eq!(info.connectivity, 16);
        assert_eq!(info.expansion_add, 64);
    }

    #[test]
    fn memory_usage_grows() {
        let mut vs = make_set(128);
        let base = vs.memory_usage();

        vs.add("a", &vec![0.0; 128]).unwrap();
        let with_one = vs.memory_usage();
        assert!(with_one > base);

        vs.add("b", &vec![0.0; 128]).unwrap();
        assert!(vs.memory_usage() > with_one);
    }

    #[test]
    fn try_clone_preserves_data() {
        let mut vs = make_set(3);
        vs.add("a", &[1.0, 2.0, 3.0]).unwrap();
        vs.add("b", &[4.0, 5.0, 6.0]).unwrap();

        let cloned = vs.try_clone().unwrap();
        assert_eq!(cloned.len(), 2);
        assert_eq!(cloned.get("a").unwrap(), vec![1.0, 2.0, 3.0]);
        assert_eq!(cloned.get("b").unwrap(), vec![4.0, 5.0, 6.0]);
        assert_eq!(vs, cloned);
    }

    #[test]
    fn partial_eq() {
        let mut a = make_set(3);
        a.add("x", &[1.0, 0.0, 0.0]).unwrap();

        let mut b = make_set(3);
        b.add("x", &[1.0, 0.0, 0.0]).unwrap();

        assert_eq!(a, b);
    }

    #[test]
    fn l2_metric() {
        let mut vs = VectorSet::new(
            2,
            VectorIndexConfig {
                metric: DistanceMetric::L2,
                ..default_config()
            },
        )
        .unwrap();
        vs.add("origin", &[0.0, 0.0]).unwrap();
        vs.add("far", &[10.0, 10.0]).unwrap();

        let results = vs.search(&[0.1, 0.1], 1, 0).unwrap();
        assert_eq!(results[0].element, "origin");
    }

    #[test]
    fn different_quantization() {
        // F16 should work, though values may lose precision
        let mut vs = VectorSet::new(
            3,
            VectorIndexConfig {
                quantization: QuantizationType::F16,
                ..default_config()
            },
        )
        .unwrap();
        vs.add("a", &[1.0, 0.0, 0.0]).unwrap();
        assert_eq!(vs.len(), 1);

        let vec = vs.get("a").unwrap();
        assert!((vec[0] - 1.0).abs() < 0.01);
    }

    #[test]
    fn reject_nan_in_add() {
        let mut vs = make_set(3);
        let err = vs.add("bad", &[1.0, f32::NAN, 0.0]).unwrap_err();
        assert!(matches!(err, VectorError::NonFinite));
        assert_eq!(vs.len(), 0);
    }

    #[test]
    fn reject_infinity_in_add() {
        let mut vs = make_set(3);
        let err = vs.add("bad", &[f32::INFINITY, 0.0, 0.0]).unwrap_err();
        assert!(matches!(err, VectorError::NonFinite));
    }

    #[test]
    fn reject_nan_in_search() {
        let mut vs = make_set(3);
        vs.add("a", &[1.0, 0.0, 0.0]).unwrap();
        let err = vs.search(&[f32::NAN, 0.0, 0.0], 1, 0).unwrap_err();
        assert!(matches!(err, VectorError::NonFinite));
    }

    #[test]
    fn search_ef_does_not_leak_between_calls() {
        let mut vs = make_set(3);
        vs.add("a", &[1.0, 0.0, 0.0]).unwrap();
        vs.add("b", &[0.0, 1.0, 0.0]).unwrap();

        let r1 = vs.search(&[0.9, 0.1, 0.0], 1, 200).unwrap();
        assert_eq!(r1.len(), 1);

        let r2 = vs.search(&[0.9, 0.1, 0.0], 1, 0).unwrap();
        assert_eq!(r2.len(), 1);
        assert_eq!(r2[0].element, r1[0].element);
    }

    #[test]
    fn u8_round_trip_metric() {
        for metric in [
            DistanceMetric::Cosine,
            DistanceMetric::L2,
            DistanceMetric::InnerProduct,
        ] {
            let byte: u8 = metric.into();
            assert_eq!(DistanceMetric::from_u8(byte), metric);
        }
    }

    #[test]
    fn u8_round_trip_quantization() {
        for quant in [
            QuantizationType::F32,
            QuantizationType::F16,
            QuantizationType::I8,
        ] {
            let byte: u8 = quant.into();
            assert_eq!(QuantizationType::from_u8(byte), quant);
        }
    }

    #[test]
    fn data_bytes_tracks_names() {
        let mut vs = make_set(3);
        assert_eq!(vs.data_bytes, 0);

        vs.add("abc", &[1.0, 0.0, 0.0]).unwrap();
        assert_eq!(vs.data_bytes, 3);

        // updating the same element leaves data_bytes unchanged
        vs.add("abc", &[0.0, 1.0, 0.0]).unwrap();
        assert_eq!(vs.data_bytes, 3);

        vs.add("xy", &[0.0, 0.0, 1.0]).unwrap();
        assert_eq!(vs.data_bytes, 5);

        vs.remove("abc");
        assert_eq!(vs.data_bytes, 2);

        vs.remove("xy");
        assert_eq!(vs.data_bytes, 0);
    }

    #[test]
    fn add_pre_validated_works() {
        let mut vs = make_set(3);
        let added = vs.add_pre_validated("a", &[1.0, 0.0, 0.0]).unwrap();
        assert!(added);
        assert_eq!(vs.len(), 1);
        assert_eq!(vs.get("a").unwrap(), vec![1.0, 0.0, 0.0]);

        let added = vs.add_pre_validated("a", &[0.0, 1.0, 0.0]).unwrap();
        assert!(!added);
        assert_eq!(vs.get("a").unwrap(), vec![0.0, 1.0, 0.0]);
    }

    #[test]
    fn batch_parallel_basic() {
        let mut vs = make_set(3);
        let entries: Vec<(String, Vec<f32>)> = vec![
            ("a".into(), vec![1.0, 0.0, 0.0]),
            ("b".into(), vec![0.0, 1.0, 0.0]),
            ("c".into(), vec![0.0, 0.0, 1.0]),
        ];
        let result = vs.add_batch_parallel(&entries).unwrap();
        assert_eq!(result.added_count, 3);
        assert!(result.error.is_none());
        assert_eq!(vs.len(), 3);
        assert_eq!(vs.get("a").unwrap(), vec![1.0, 0.0, 0.0]);
        assert_eq!(vs.get("b").unwrap(), vec![0.0, 1.0, 0.0]);
        assert_eq!(vs.get("c").unwrap(), vec![0.0, 0.0, 1.0]);
    }

    #[test]
    fn batch_parallel_with_updates() {
        let mut vs = make_set(3);
        vs.add("a", &[1.0, 0.0, 0.0]).unwrap();

        let entries: Vec<(String, Vec<f32>)> = vec![
            ("a".into(), vec![0.0, 1.0, 0.0]), // update
            ("b".into(), vec![0.0, 0.0, 1.0]), // new
        ];
        let result = vs.add_batch_parallel(&entries).unwrap();
        assert_eq!(result.added_count, 1);
        assert!(result.error.is_none());
        assert_eq!(vs.len(), 2);
        assert_eq!(vs.get("a").unwrap(), vec![0.0, 1.0, 0.0]);
        assert_eq!(vs.get("b").unwrap(), vec![0.0, 0.0, 1.0]);
    }

    #[test]
    fn batch_parallel_empty() {
        let mut vs = make_set(3);
        let entries: Vec<(String, Vec<f32>)> = vec![];
        let result = vs.add_batch_parallel(&entries).unwrap();
        assert_eq!(result.added_count, 0);
        assert_eq!(vs.len(), 0);
    }

    #[test]
    fn batch_parallel_large_triggers_threading() {
        let mut vs = make_set(16);
        let entries: Vec<(String, Vec<f32>)> = (0..512)
            .map(|i| (format!("elem_{i}"), vec![i as f32 / 512.0; 16]))
            .collect();
        let result = vs.add_batch_parallel(&entries).unwrap();
        assert_eq!(result.added_count, 512);
        assert!(result.error.is_none());
        assert_eq!(vs.len(), 512);

        for i in 0..512 {
            assert!(vs.get(&format!("elem_{i}")).is_some());
        }
    }

    #[test]
    fn batch_parallel_search_quality() {
        // Insert >= 256 vectors distributed over the sphere (with x <= 0.7) so
        // add_batch_parallel exercises the parallel path and the HNSW graph
        // stays well-connected up to "x-axis" at [1.0, 0.0, 0.0].
        let mut vs = make_set(3);
        let mut entries: Vec<(String, Vec<f32>)> = (0..260)
            .map(|i| {
                let x = -0.9 + 1.6 * (i as f32 / 260.0);
                let r = (1.0 - x * x).sqrt();
                let theta = (i as f32 + 1.0) * 2.399_963_2; // golden angle
                (
                    format!("other_{i}"),
                    vec![x, r * theta.cos(), r * theta.sin()],
                )
            })
            .collect();
        entries.push(("x-axis".into(), vec![1.0, 0.0, 0.0]));

        let result = vs.add_batch_parallel(&entries).unwrap();
        assert_eq!(result.added_count, 261);

        let results = vs.search(&[0.99, 0.05, 0.0], 1, 0).unwrap();
        assert_eq!(results[0].element, "x-axis");
    }

    #[test]
    fn memory_usage_consistent() {
        let mut vs = make_set(128);
        let base = vs.memory_usage();
        assert_eq!(base, VectorSet::BASE_OVERHEAD + vs.index.memory_usage());

        vs.add("hello", &vec![0.0; 128]).unwrap();
        let expected = VectorSet::BASE_OVERHEAD
            + vs.index.memory_usage()
            + 5 // "hello".len()
            + VectorSet::PER_ELEMENT_MAP_OVERHEAD;
        assert_eq!(vs.memory_usage(), expected);

        // Removing an element drops its map/name overhead while retaining the
        // native usearch tombstone memory until the key itself is dropped.
        assert!(vs.remove("hello"));
        assert_eq!(
            vs.memory_usage(),
            VectorSet::BASE_OVERHEAD + vs.index.memory_usage()
        );
    }

    #[test]
    fn connectivity_zero_normalizes_to_default_and_accounts_native_memory() {
        let cfg_zero = VectorIndexConfig {
            connectivity: 0,
            ..default_config()
        };
        let cfg_default = VectorIndexConfig {
            connectivity: VectorSet::DEFAULT_CONNECTIVITY,
            ..default_config()
        };
        assert_eq!(
            cfg_zero.per_element_bytes(64),
            cfg_default.per_element_bytes(64)
        );

        let vs = VectorSet::new(64, cfg_zero).unwrap();
        assert_eq!(vs.connectivity(), VectorSet::DEFAULT_CONNECTIVITY);
        assert_eq!(vs.info().connectivity, VectorSet::DEFAULT_CONNECTIVITY);
        assert!(vs.index.memory_usage() > 0);
        assert_eq!(
            vs.memory_usage(),
            VectorSet::BASE_OVERHEAD + vs.index.memory_usage()
        );

        let big = VectorSet::with_capacity(64, cfg_zero, 256).unwrap();
        assert!(big.index.capacity() >= 256);
        assert!(big.memory_usage() > vs.memory_usage());
    }
}
