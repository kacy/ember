//! Probabilistic HyperLogLog cardinality estimator (p = 14, m = 16,384).
//!
//! Uses a dual representation:
//! - **Sparse**: a sorted `Vec<u32>` packing `(register_index << 6) | value` for
//!   non-zero registers. Keeps small HyperLogLogs compact in memory.
//! - **Dense**: a boxed 12,288-byte array storing all 16,384 6-bit registers
//!   packed 4-per-3 bytes (matching Redis's exact 12 KiB dense footprint).
//!
//! Automatic promotion from sparse to dense happens once the number of non-zero
//! registers exceeds `SPARSE_MAX_ENTRIES` (1,024). Hashing uses deterministic
//! MurmurHash64A with seed `0xadc83b19` in pure safe Rust so estimates are
//! identical across restarts, architectures, and replicas.
//!
//! Cardinality estimates are cached in an [`AtomicU64`] and invalidated on any
//! register mutation so repeated `PFCOUNT` queries are O(1).

use std::cmp::Ordering;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use bytes::Bytes;
use thiserror::Error;

/// Precision bits (p = 14 -> 16,384 registers, ~0.81% standard error).
const HLL_P: usize = 14;

/// Remaining hash bits inspected for leading/trailing zeros (64 - 14 = 50).
const HLL_Q: usize = 64 - HLL_P;

/// Total number of registers (2^14 = 16,384).
const HLL_REGISTERS: usize = 1 << HLL_P;

/// Bitmask extracting the register index from the low 14 hash bits.
const HLL_P_MASK: usize = HLL_REGISTERS - 1;

/// Bits per register in dense representation (holds values 0..=63; valid rho in 0..=51).
const HLL_BITS: usize = 6;

/// Packed dense representation size in bytes: 16,384 * 6 / 8 = 12,288 bytes (12 KiB).
pub const HLL_DENSE_SIZE: usize = (HLL_REGISTERS * HLL_BITS) / 8;

/// Maximum number of non-zero registers retained in sparse representation before
/// promoting to dense. At 4 bytes/entry, 1,024 entries = 4 KiB (1/3 of dense).
const SPARSE_MAX_ENTRIES: usize = 1_024;

/// MurmurHash64A seed matching Redis's HyperLogLog hash seed.
const HLL_HASH_SEED: u64 = 0xadc8_3b19;

/// Sentinel value in `cached_count` indicating the cache must be recomputed.
const CACHE_INVALID: u64 = u64::MAX;

/// Standard HyperLogLog bias-correction constant for m = 16,384:
/// α_m = 0.7213 / (1 + 1.079 / m).
const ALPHA_M: f64 = 0.7213 / (1.0 + 1.079 / (HLL_REGISTERS as f64));

/// Precomputed α_m × m² for the harmonic mean numerator.
const ALPHA_M_SQ: f64 = ALPHA_M * (HLL_REGISTERS as f64) * (HLL_REGISTERS as f64);

/// LinearCounting fallback threshold: E ≤ 2.5 × m.
const LINEAR_COUNTING_THRESHOLD: f64 = 2.5 * (HLL_REGISTERS as f64);

/// 2^64 as `f64`, used for large-range hash-collision correction on 64-bit hashes.
const TWO_POW_64: f64 = 18_446_744_073_709_551_616.0;

/// Large-range correction threshold: E > 2^64 / 30.
const LARGE_RANGE_THRESHOLD: f64 = TWO_POW_64 / 30.0;

/// Precomputed table of `2.0^(-r)` for every 6-bit register value `r ∈ 0..64`.
const INV_POW2: [f64; 64] = {
    let mut table = [0.0f64; 64];
    let mut i = 0;
    let mut val = 1.0f64;
    while i < 64 {
        table[i] = val;
        val *= 0.5;
        i += 1;
    }
    table
};

// Keep core and persistence dense byte lengths statically locked in sync.
const _: () = assert!(HLL_DENSE_SIZE == ember_persistence::HLL_DENSE_SIZE);

/// Error returned when decoding HyperLogLog register bytes fails.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HllError {
    /// Register byte slice did not match the exact packed dense byte length.
    #[error("invalid hyperloglog dense byte length: expected {expected}, got {actual}")]
    InvalidDenseLength { expected: usize, actual: usize },
}

/// Internal storage representation of a [`HyperLogLog`].
#[derive(Debug, Clone)]
enum HllRepr {
    /// Sorted list of packed `(register_index << 6) | register_value` entries
    /// for all non-zero registers (`value > 0`).
    Sparse(Vec<u32>),
    /// 16,384 6-bit registers packed little-endian into 12,288 bytes (4 registers per 3 bytes).
    Dense(Box<[u8; HLL_DENSE_SIZE]>),
}

/// A 14-bit precision HyperLogLog cardinality estimator.
#[derive(Debug)]
pub struct HyperLogLog {
    repr: HllRepr,
    /// Cached cardinality estimate (`CACHE_INVALID` when dirty).
    cached_count: AtomicU64,
}

impl Default for HyperLogLog {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for HyperLogLog {
    fn clone(&self) -> Self {
        Self {
            repr: self.repr.clone(),
            cached_count: AtomicU64::new(self.cached_count.load(AtomicOrdering::Relaxed)),
        }
    }
}

impl PartialEq for HyperLogLog {
    fn eq(&self, other: &Self) -> bool {
        match (&self.repr, &other.repr) {
            (HllRepr::Sparse(a), HllRepr::Sparse(b)) => a == b,
            (HllRepr::Dense(a), HllRepr::Dense(b)) => a == b,
            (HllRepr::Sparse(sparse), HllRepr::Dense(dense))
            | (HllRepr::Dense(dense), HllRepr::Sparse(sparse)) => {
                // Compare every register logically across representations.
                let mut sp_idx = 0usize;
                for reg_idx in 0..HLL_REGISTERS {
                    let expected = if sp_idx < sparse.len() {
                        let (idx, val) = unpack_sparse(sparse[sp_idx]);
                        if usize::from(idx) == reg_idx {
                            sp_idx += 1;
                            val
                        } else {
                            0
                        }
                    } else {
                        0
                    };
                    if dense_get(dense, reg_idx) != expected {
                        return false;
                    }
                }
                true
            }
        }
    }
}

impl Eq for HyperLogLog {}

impl HyperLogLog {
    /// Worst-case memory usage of a dense `HyperLogLog` (struct + 12 KiB registers).
    pub const MAX_MEMORY_USAGE: usize = std::mem::size_of::<Self>() + HLL_DENSE_SIZE;

    /// Creates a new, empty sparse `HyperLogLog` with cardinality 0.
    pub fn new() -> Self {
        Self {
            repr: HllRepr::Sparse(Vec::new()),
            cached_count: AtomicU64::new(0),
        }
    }

    /// Returns the Redis `OBJECT ENCODING` name: `"sparse"` or `"dense"`.
    #[inline]
    pub fn encoding_name(&self) -> &'static str {
        match self.repr {
            HllRepr::Sparse(_) => "sparse",
            HllRepr::Dense(_) => "dense",
        }
    }

    /// Returns `true` if the HyperLogLog currently uses the compact sparse representation.
    #[inline]
    pub fn is_sparse(&self) -> bool {
        matches!(self.repr, HllRepr::Sparse(_))
    }

    /// Returns the estimated heap memory usage of this HyperLogLog in bytes.
    #[inline]
    pub fn memory_usage(&self) -> usize {
        let base = std::mem::size_of::<Self>();
        match &self.repr {
            HllRepr::Sparse(entries) => base + entries.len() * std::mem::size_of::<u32>(),
            HllRepr::Dense(_) => base + HLL_DENSE_SIZE,
        }
    }

    /// Estimates the worst-case memory increase for adding `elem_count` elements
    /// to this existing HyperLogLog (accounting for possible sparse→dense promotion).
    pub(crate) fn estimated_add_increase(&self, elem_count: usize) -> usize {
        match &self.repr {
            HllRepr::Dense(_) => 0,
            HllRepr::Sparse(entries) => {
                let cur_bytes = entries.len() * std::mem::size_of::<u32>();
                if entries.len().saturating_add(elem_count) > SPARSE_MAX_ENTRIES {
                    HLL_DENSE_SIZE.saturating_sub(cur_bytes)
                } else {
                    elem_count.saturating_mul(std::mem::size_of::<u32>())
                }
            }
        }
    }

    /// Estimates the worst-case initial memory usage for creating a new
    /// HyperLogLog and adding `elem_count` elements.
    pub(crate) fn estimated_new_size(elem_count: usize) -> usize {
        let base = std::mem::size_of::<Self>();
        if elem_count > SPARSE_MAX_ENTRIES {
            base + HLL_DENSE_SIZE
        } else {
            base + elem_count.saturating_mul(std::mem::size_of::<u32>())
        }
    }

    /// Estimates the exact in-memory footprint [`from_dense_bytes`](Self::from_dense_bytes)
    /// will occupy (sparse when at most `SPARSE_MAX_ENTRIES` registers are non-zero,
    /// dense otherwise) without allocating.
    pub(crate) fn estimated_memory_from_dense_bytes(bytes: &[u8]) -> usize {
        let Ok(arr): Result<&[u8; HLL_DENSE_SIZE], _> = bytes.try_into() else {
            return Self::MAX_MEMORY_USAGE;
        };
        let mut non_zero = 0usize;
        for &chunk in arr.as_chunks::<3>().0 {
            if (chunk[0] | chunk[1] | chunk[2]) == 0 {
                continue;
            }
            for val in unpack_dense_quad(chunk) {
                if val != 0 {
                    non_zero += 1;
                    if non_zero > SPARSE_MAX_ENTRIES {
                        return Self::MAX_MEMORY_USAGE;
                    }
                }
            }
        }
        std::mem::size_of::<Self>() + non_zero * std::mem::size_of::<u32>()
    }

    /// Adds a single binary-safe element to the HyperLogLog.
    ///
    /// Returns `true` if at least one register was updated (cardinality estimate
    /// may have changed), or `false` if no register was altered.
    pub fn add(&mut self, element: &[u8]) -> bool {
        let (idx, rho) = hash_to_index_and_rho(element);
        let changed = self.set_register_max(idx, rho);
        if changed {
            self.invalidate_cache();
        }
        changed
    }

    /// Adds multiple binary-safe elements to the HyperLogLog.
    ///
    /// Returns `true` if at least one register was updated.
    pub fn add_all(&mut self, elements: &[Bytes]) -> bool {
        let mut changed = false;
        for elem in elements {
            let (idx, rho) = hash_to_index_and_rho(elem);
            if self.set_register_max(idx, rho) {
                changed = true;
            }
        }
        if changed {
            self.invalidate_cache();
        }
        changed
    }

    /// Merges `other` into `self` by taking the element-wise maximum of every register.
    ///
    /// Returns `true` if any register in `self` was increased.
    pub fn merge(&mut self, other: &HyperLogLog) -> bool {
        let changed = match (&mut self.repr, &other.repr) {
            (HllRepr::Sparse(dst), HllRepr::Sparse(src)) => {
                if src.is_empty() {
                    return false;
                }
                let mut merged =
                    Vec::with_capacity((dst.len() + src.len()).min(SPARSE_MAX_ENTRIES + 1));
                let (mut i, mut j) = (0usize, 0usize);
                let mut any_changed = false;

                while i < dst.len() && j < src.len() {
                    let (ia, va) = unpack_sparse(dst[i]);
                    let (ib, vb) = unpack_sparse(src[j]);
                    match ia.cmp(&ib) {
                        Ordering::Less => {
                            merged.push(dst[i]);
                            i += 1;
                        }
                        Ordering::Greater => {
                            merged.push(src[j]);
                            any_changed = true;
                            j += 1;
                        }
                        Ordering::Equal => {
                            if vb > va {
                                merged.push(pack_sparse(ia, vb));
                                any_changed = true;
                            } else {
                                merged.push(dst[i]);
                            }
                            i += 1;
                            j += 1;
                        }
                    }
                }
                merged.extend_from_slice(&dst[i..]);
                if j < src.len() {
                    merged.extend_from_slice(&src[j..]);
                    any_changed = true;
                }

                if merged.len() > SPARSE_MAX_ENTRIES {
                    let mut dense = Box::new([0u8; HLL_DENSE_SIZE]);
                    fill_dense_from_sparse(&merged, &mut dense);
                    self.repr = HllRepr::Dense(dense);
                } else {
                    *dst = merged;
                }
                any_changed
            }
            (HllRepr::Dense(dst), HllRepr::Sparse(src)) => {
                let mut any_changed = false;
                for &entry in src {
                    let (idx, val) = unpack_sparse(entry);
                    let idx_usize = usize::from(idx);
                    if val > dense_get(dst, idx_usize) {
                        dense_set(dst, idx_usize, val);
                        any_changed = true;
                    }
                }
                any_changed
            }
            (HllRepr::Sparse(_), HllRepr::Dense(src)) => {
                self.promote_to_dense();
                let HllRepr::Dense(dst) = &mut self.repr else {
                    unreachable!("just promoted to dense");
                };
                merge_dense_into(dst, src)
            }
            (HllRepr::Dense(dst), HllRepr::Dense(src)) => merge_dense_into(dst, src),
        };

        if changed {
            self.invalidate_cache();
        }
        changed
    }

    /// Returns the approximated cardinality of the set.
    ///
    /// Cached in O(1) until the next register mutation.
    pub fn count(&self) -> u64 {
        let cached = self.cached_count.load(AtomicOrdering::Relaxed);
        if cached != CACHE_INVALID {
            return cached;
        }
        let est = self.compute_count();
        if est != CACHE_INVALID {
            self.cached_count.store(est, AtomicOrdering::Relaxed);
        }
        est
    }

    /// Returns the value of register `idx` (`0..16384`).
    pub fn register(&self, idx: usize) -> u8 {
        debug_assert!(idx < HLL_REGISTERS);
        match &self.repr {
            HllRepr::Sparse(entries) => {
                let target = idx as u16;
                entries
                    .binary_search_by_key(&target, |&e| unpack_sparse(e).0)
                    .map_or(0, |pos| unpack_sparse(entries[pos]).1)
            }
            HllRepr::Dense(regs) => dense_get(regs, idx),
        }
    }

    /// Serializes all 16,384 6-bit registers into the exact [`HLL_DENSE_SIZE`]
    /// (12,288-byte) packed dense format.
    pub fn to_dense_bytes(&self) -> Bytes {
        match &self.repr {
            HllRepr::Dense(regs) => Bytes::copy_from_slice(&regs[..]),
            HllRepr::Sparse(entries) => {
                let mut buf = vec![0u8; HLL_DENSE_SIZE];
                let arr: &mut [u8; HLL_DENSE_SIZE] = buf
                    .as_mut_slice()
                    .try_into()
                    .expect("vec has exact HLL_DENSE_SIZE length");
                fill_dense_from_sparse(entries, arr);
                Bytes::from(buf)
            }
        }
    }

    /// Reconstructs a `HyperLogLog` from exact [`HLL_DENSE_SIZE`] packed dense bytes.
    ///
    /// Automatically uses the sparse representation when at most
    /// `SPARSE_MAX_ENTRIES` registers are non-zero, preserving low memory
    /// footprint across snapshot/AOF recovery while round-tripping byte-for-byte
    /// identically through [`to_dense_bytes`](Self::to_dense_bytes).
    pub fn from_dense_bytes(bytes: &[u8]) -> Result<Self, HllError> {
        let arr: &[u8; HLL_DENSE_SIZE] =
            bytes.try_into().map_err(|_| HllError::InvalidDenseLength {
                expected: HLL_DENSE_SIZE,
                actual: bytes.len(),
            })?;

        let mut sparse = Vec::new();
        for (group, &chunk) in arr.as_chunks::<3>().0.iter().enumerate() {
            if (chunk[0] | chunk[1] | chunk[2]) == 0 {
                continue;
            }
            let base = (group * 4) as u16;
            for (offset, val) in unpack_dense_quad(chunk).into_iter().enumerate() {
                if val == 0 {
                    continue;
                }
                if sparse.len() >= SPARSE_MAX_ENTRIES {
                    let mut dense = Box::new([0u8; HLL_DENSE_SIZE]);
                    dense.copy_from_slice(arr);
                    return Ok(Self {
                        repr: HllRepr::Dense(dense),
                        cached_count: AtomicU64::new(CACHE_INVALID),
                    });
                }
                sparse.push(pack_sparse(base + offset as u16, val));
            }
        }

        let cached = if sparse.is_empty() { 0 } else { CACHE_INVALID };
        Ok(Self {
            repr: HllRepr::Sparse(sparse),
            cached_count: AtomicU64::new(cached),
        })
    }

    #[inline]
    fn invalidate_cache(&mut self) {
        *self.cached_count.get_mut() = CACHE_INVALID;
    }

    fn set_register_max(&mut self, idx: u16, rho: u8) -> bool {
        debug_assert!(usize::from(idx) < HLL_REGISTERS);
        debug_assert!(rho > 0 && rho <= 63);
        match &mut self.repr {
            HllRepr::Sparse(entries) => {
                match entries.binary_search_by_key(&idx, |&e| unpack_sparse(e).0) {
                    Ok(pos) => {
                        let (_, old) = unpack_sparse(entries[pos]);
                        if rho > old {
                            entries[pos] = pack_sparse(idx, rho);
                            true
                        } else {
                            false
                        }
                    }
                    Err(pos) => {
                        if entries.len() >= SPARSE_MAX_ENTRIES {
                            self.promote_to_dense();
                            let HllRepr::Dense(regs) = &mut self.repr else {
                                unreachable!("just promoted to dense");
                            };
                            dense_set(regs, usize::from(idx), rho);
                        } else {
                            entries.insert(pos, pack_sparse(idx, rho));
                        }
                        true
                    }
                }
            }
            HllRepr::Dense(regs) => {
                let idx_usize = usize::from(idx);
                let old = dense_get(regs, idx_usize);
                if rho > old {
                    dense_set(regs, idx_usize, rho);
                    true
                } else {
                    false
                }
            }
        }
    }

    fn promote_to_dense(&mut self) {
        let HllRepr::Sparse(entries) = &self.repr else {
            return;
        };
        let mut dense = Box::new([0u8; HLL_DENSE_SIZE]);
        fill_dense_from_sparse(entries, &mut dense);
        self.repr = HllRepr::Dense(dense);
    }

    fn compute_count(&self) -> u64 {
        let (sum, zeros) = match &self.repr {
            HllRepr::Sparse(entries) => {
                let zeros = HLL_REGISTERS - entries.len();
                let mut sum = zeros as f64;
                for &entry in entries {
                    let (_, val) = unpack_sparse(entry);
                    sum += INV_POW2[usize::from(val)];
                }
                (sum, zeros)
            }
            HllRepr::Dense(regs) => {
                let mut sum = 0.0f64;
                let mut zeros = 0usize;
                for &chunk in regs.as_chunks::<3>().0 {
                    let [r0, r1, r2, r3] = unpack_dense_quad(chunk);
                    sum += INV_POW2[usize::from(r0)]
                        + INV_POW2[usize::from(r1)]
                        + INV_POW2[usize::from(r2)]
                        + INV_POW2[usize::from(r3)];
                    zeros += usize::from(r0 == 0)
                        + usize::from(r1 == 0)
                        + usize::from(r2 == 0)
                        + usize::from(r3 == 0);
                }
                (sum, zeros)
            }
        };

        let mut est = ALPHA_M_SQ / sum;
        if est <= LINEAR_COUNTING_THRESHOLD && zeros > 0 {
            est = (HLL_REGISTERS as f64) * ((HLL_REGISTERS as f64) / (zeros as f64)).ln();
        } else if est > LARGE_RANGE_THRESHOLD {
            if est < TWO_POW_64 {
                est = -TWO_POW_64 * (1.0 - est / TWO_POW_64).ln();
            } else {
                return u64::MAX;
            }
        }

        if !est.is_finite() || est <= 0.0 {
            0
        } else if est >= u64::MAX as f64 {
            u64::MAX
        } else {
            est.round() as u64
        }
    }
}

/// Deterministic MurmurHash64A in pure safe Rust (endian-independent, matches
/// Redis's `MurmurHash64A` for HyperLogLog).
fn murmurhash64a(data: &[u8], seed: u64) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;

    let mut h = seed ^ (data.len() as u64).wrapping_mul(M);
    let (chunks, rem) = data.as_chunks::<8>();

    for chunk in chunks {
        let mut k = u64::from_le_bytes(*chunk);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h ^= k;
        h = h.wrapping_mul(M);
    }

    if !rem.is_empty() {
        let mut tail = 0u64;
        for (i, &byte) in rem.iter().enumerate() {
            tail |= u64::from(byte) << (i * 8);
        }
        h ^= tail;
        h = h.wrapping_mul(M);
    }

    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^= h >> R;
    h
}

/// Hashes `element` and extracts `(register_index ∈ 0..16384, rho ∈ 1..=51)`.
#[inline]
fn hash_to_index_and_rho(element: &[u8]) -> (u16, u8) {
    let hash = murmurhash64a(element, HLL_HASH_SEED);
    let idx = (hash & (HLL_P_MASK as u64)) as u16;
    // Set sentinel bit at position HLL_Q (= 50) so trailing_zeros never exceeds 50.
    let rest = (hash >> HLL_P) | (1u64 << HLL_Q);
    let rho = (rest.trailing_zeros() + 1) as u8;
    (idx, rho)
}

#[inline]
const fn pack_sparse(idx: u16, val: u8) -> u32 {
    ((idx as u32) << 6) | ((val & 0x3F) as u32)
}

#[inline]
const fn unpack_sparse(entry: u32) -> (u16, u8) {
    ((entry >> 6) as u16, (entry & 0x3F) as u8)
}

#[inline]
fn dense_get(regs: &[u8; HLL_DENSE_SIZE], idx: usize) -> u8 {
    let base = (idx >> 2) * 3;
    match idx & 3 {
        0 => regs[base] & 0x3F,
        1 => (regs[base] >> 6) | ((regs[base + 1] & 0x0F) << 2),
        2 => (regs[base + 1] >> 4) | ((regs[base + 2] & 0x03) << 4),
        _ => regs[base + 2] >> 2,
    }
}

#[inline]
fn dense_set(regs: &mut [u8; HLL_DENSE_SIZE], idx: usize, val: u8) {
    debug_assert!(val <= 0x3F);
    let v = val & 0x3F;
    let base = (idx >> 2) * 3;
    match idx & 3 {
        0 => {
            regs[base] = (regs[base] & 0xC0) | v;
        }
        1 => {
            regs[base] = (regs[base] & 0x3F) | (v << 6);
            regs[base + 1] = (regs[base + 1] & 0xF0) | (v >> 2);
        }
        2 => {
            regs[base + 1] = (regs[base + 1] & 0x0F) | (v << 4);
            regs[base + 2] = (regs[base + 2] & 0xFC) | (v >> 4);
        }
        _ => {
            regs[base + 2] = (regs[base + 2] & 0x03) | (v << 2);
        }
    }
}

#[inline(always)]
const fn unpack_dense_quad([b0, b1, b2]: [u8; 3]) -> [u8; 4] {
    [
        b0 & 0x3F,
        (b0 >> 6) | ((b1 & 0x0F) << 2),
        (b1 >> 4) | ((b2 & 0x03) << 4),
        b2 >> 2,
    ]
}

#[inline(always)]
const fn pack_dense_quad([r0, r1, r2, r3]: [u8; 4]) -> [u8; 3] {
    [r0 | (r1 << 6), (r1 >> 2) | (r2 << 4), (r2 >> 4) | (r3 << 2)]
}

fn fill_dense_from_sparse(entries: &[u32], dst: &mut [u8; HLL_DENSE_SIZE]) {
    for &entry in entries {
        let (idx, val) = unpack_sparse(entry);
        dense_set(dst, usize::from(idx), val);
    }
}

/// Element-wise max of two packed 6-bit dense register arrays (4 registers per 3-byte chunk).
/// Returns `true` if any register in `dst` increased.
fn merge_dense_into(dst: &mut [u8; HLL_DENSE_SIZE], src: &[u8; HLL_DENSE_SIZE]) -> bool {
    let mut changed = false;
    for (dst_chunk, &src_chunk) in dst
        .as_chunks_mut::<3>()
        .0
        .iter_mut()
        .zip(src.as_chunks::<3>().0)
    {
        if *dst_chunk == src_chunk {
            continue;
        }
        let d = unpack_dense_quad(*dst_chunk);
        let s = unpack_dense_quad(src_chunk);
        let m = [
            d[0].max(s[0]),
            d[1].max(s[1]),
            d[2].max(s[2]),
            d[3].max(s[3]),
        ];
        if m != d {
            *dst_chunk = pack_dense_quad(m);
            changed = true;
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn murmurhash64a_is_deterministic_and_handles_all_tail_lengths() {
        // Test empty and every remainder length 0..=16.
        for len in 0..=16 {
            let data: Vec<u8> = (0..len)
                .map(|i| (i as u8).wrapping_mul(31).wrapping_add(7))
                .collect();
            let h1 = murmurhash64a(&data, HLL_HASH_SEED);
            let h2 = murmurhash64a(&data, HLL_HASH_SEED);
            assert_eq!(h1, h2);
        }
        // Distinct inputs produce distinct hashes.
        assert_ne!(
            murmurhash64a(b"foo", HLL_HASH_SEED),
            murmurhash64a(b"bar", HLL_HASH_SEED)
        );
        // Empty slice with seed 0 is 0 in standard MurmurHash64A.
        assert_eq!(murmurhash64a(b"", 0), 0);
    }

    #[test]
    fn packed_6bit_register_get_set_preserves_neighbors() {
        let mut regs = [0u8; HLL_DENSE_SIZE];
        for i in 0..HLL_REGISTERS {
            let val = ((i * 37 + 13) % 64) as u8;
            dense_set(&mut regs, i, val);
        }
        for i in 0..HLL_REGISTERS {
            let expected = ((i * 37 + 13) % 64) as u8;
            assert_eq!(dense_get(&regs, i), expected, "register {i} mismatch");
        }
    }

    #[test]
    fn cardinality_accuracy_across_scales() {
        let mut hll = HyperLogLog::new();
        assert_eq!(hll.count(), 0);
        assert!(hll.is_sparse());
        assert_eq!(hll.encoding_name(), "sparse");

        // Check accuracy across N = 1, 10, 100, 1_000, 10_000, 100_000
        let checkpoints: &[(usize, f64)] = &[
            (1, 0.0),
            (10, 0.15),
            (100, 0.05),
            (1_000, 0.03),
            (10_000, 0.03),
            (100_000, 0.03),
        ];

        let mut inserted = 0usize;
        for &(target, max_rel_err) in checkpoints {
            while inserted < target {
                let elem = format!("element:{inserted}");
                hll.add(elem.as_bytes());
                inserted += 1;
            }
            let est = hll.count();
            // Repeated count uses cache and returns identical result.
            assert_eq!(hll.count(), est);
            if target == 1 {
                assert_eq!(est, 1);
            } else {
                let rel_err = (est as f64 - target as f64).abs() / (target as f64);
                assert!(
                    rel_err <= max_rel_err,
                    "N={target}: estimate {est} had relative error {:.4} > {max_rel_err}",
                    rel_err
                );
            }
        }
        assert!(!hll.is_sparse());
        assert_eq!(hll.encoding_name(), "dense");
    }

    #[test]
    fn duplicate_add_returns_false_and_preserves_cache() {
        let mut hll = HyperLogLog::new();
        assert!(hll.add(b"alpha"));
        assert_eq!(hll.count(), 1);
        // Adding same element again alters no register.
        assert!(!hll.add(b"alpha"));
        assert_eq!(hll.count(), 1);
    }

    #[test]
    fn sparse_to_dense_promotion_is_exact() {
        let mut hll = HyperLogLog::new();
        let mut reference_dense = Box::new([0u8; HLL_DENSE_SIZE]);
        let mut promoted = false;

        for i in 0..3_000usize {
            let elem = format!("promo:{i}");
            let was_sparse = hll.is_sparse();
            hll.add(elem.as_bytes());
            let (idx, rho) = hash_to_index_and_rho(elem.as_bytes());
            if rho > dense_get(&reference_dense, usize::from(idx)) {
                dense_set(&mut reference_dense, usize::from(idx), rho);
            }
            if was_sparse && !hll.is_sparse() {
                promoted = true;
                // Immediately verify register-for-register equivalence at promotion boundary.
                assert_eq!(hll.to_dense_bytes().as_ref(), &reference_dense[..]);
            }
        }
        assert!(promoted, "expected sparse -> dense promotion");
        assert_eq!(hll.to_dense_bytes().as_ref(), &reference_dense[..]);
    }

    #[test]
    fn merge_commutativity_idempotency_and_cross_representation() {
        // Build sparse A, sparse B, dense C
        let mut a = HyperLogLog::new();
        let mut b = HyperLogLog::new();
        let mut c = HyperLogLog::new();
        for i in 0..200 {
            a.add(format!("a:{i}").as_bytes());
            b.add(format!("b:{i}").as_bytes());
        }
        for i in 0..2_000 {
            c.add(format!("c:{i}").as_bytes());
        }
        assert!(a.is_sparse());
        assert!(b.is_sparse());
        assert!(!c.is_sparse());

        // Commutativity: merge(a, b) == merge(b, a)
        let mut ab = a.clone();
        assert!(ab.merge(&b));
        let mut ba = b.clone();
        assert!(ba.merge(&a));
        assert_eq!(ab, ba);
        assert_eq!(ab.count(), ba.count());
        assert!(ab.is_sparse(), "200+200 <= 1024 stays sparse");

        // Idempotency: merge(ab, b) changes nothing
        assert!(!ab.merge(&b));
        assert_eq!(ab, ba);

        // Cross-representation commutativity: sparse+dense == dense+sparse
        let mut ac = a.clone();
        assert!(ac.merge(&c));
        let mut ca = c.clone();
        assert!(ca.merge(&a));
        assert_eq!(ac, ca);
        assert_eq!(ac.to_dense_bytes(), ca.to_dense_bytes());
        assert_eq!(ac.count(), ca.count());

        // Dense + Dense
        let mut d = HyperLogLog::new();
        for i in 1_000..3_000 {
            d.add(format!("c:{i}").as_bytes());
        }
        let mut cd = c.clone();
        assert!(cd.merge(&d));
        let mut dc = d.clone();
        assert!(dc.merge(&c));
        assert_eq!(cd, dc);
        assert!(!cd.merge(&d));
    }

    #[test]
    fn dense_bytes_round_trip_and_corrupt_length_rejection() {
        // Empty
        let empty = HyperLogLog::new();
        let empty_bytes = empty.to_dense_bytes();
        assert_eq!(empty_bytes.len(), HLL_DENSE_SIZE);
        let decoded_empty = HyperLogLog::from_dense_bytes(&empty_bytes).unwrap();
        assert_eq!(decoded_empty, empty);
        assert!(decoded_empty.is_sparse());
        assert_eq!(decoded_empty.count(), 0);

        // Sparse
        let mut sparse = HyperLogLog::new();
        for i in 0..50 {
            sparse.add(format!("s:{i}").as_bytes());
        }
        let sparse_bytes = sparse.to_dense_bytes();
        let decoded_sparse = HyperLogLog::from_dense_bytes(&sparse_bytes).unwrap();
        assert_eq!(decoded_sparse, sparse);
        assert!(decoded_sparse.is_sparse());
        assert_eq!(decoded_sparse.count(), sparse.count());

        // Dense
        let mut dense = HyperLogLog::new();
        for i in 0..2_500 {
            dense.add(format!("d:{i}").as_bytes());
        }
        let dense_bytes = dense.to_dense_bytes();
        let decoded_dense = HyperLogLog::from_dense_bytes(&dense_bytes).unwrap();
        assert_eq!(decoded_dense, dense);
        assert!(!decoded_dense.is_sparse());
        assert_eq!(decoded_dense.count(), dense.count());

        // Corrupt lengths rejected
        for bad_len in [0, 1, 100, HLL_DENSE_SIZE - 1, HLL_DENSE_SIZE + 1] {
            let err = HyperLogLog::from_dense_bytes(&vec![0u8; bad_len]).unwrap_err();
            assert_eq!(
                err,
                HllError::InvalidDenseLength {
                    expected: HLL_DENSE_SIZE,
                    actual: bad_len,
                }
            );
        }
    }

    #[test]
    fn cache_invalidates_on_add_and_merge() {
        let mut h1 = HyperLogLog::new();
        h1.add(b"x");
        assert_eq!(h1.count(), 1);
        assert_ne!(h1.cached_count.load(AtomicOrdering::Relaxed), CACHE_INVALID);

        // Adding new element invalidates cache and updates count
        assert!(h1.add(b"y"));
        assert_eq!(h1.cached_count.load(AtomicOrdering::Relaxed), CACHE_INVALID);
        assert_eq!(h1.count(), 2);

        let mut h2 = HyperLogLog::new();
        h2.add(b"z");
        assert!(h1.merge(&h2));
        assert_eq!(h1.cached_count.load(AtomicOrdering::Relaxed), CACHE_INVALID);
        assert_eq!(h1.count(), 3);
    }

    #[test]
    fn value_size_stays_unchanged_with_boxed_hll() {
        assert_eq!(std::mem::size_of::<HyperLogLog>(), 32);
        assert!(HyperLogLog::new().memory_usage() <= 64);
    }
}
