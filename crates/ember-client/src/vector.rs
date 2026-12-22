//! Vector set commands (`VADD`, `VADD_BATCH`, `VSIM`, `VREM`, `VGET`, `VCARD`, `VDIM`, `VINFO`).
//!
//! Enabled by the `vector` cargo feature. Requires the server to be built
//! with the same feature enabled.

use bytes::Bytes;
use ember_protocol::types::Frame;

use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

/// One result from a [`Client::vsim`] nearest-neighbor search.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SimResult {
    /// The element name.
    pub element: Bytes,
    /// Distance from the query vector. Lower is closer (metric-dependent).
    pub distance: f32,
}

fn vsim_results(frame: Frame) -> Result<Vec<SimResult>, ClientError> {
    let pairs = decode::decode_pairs(
        frame,
        "VSIM WITHSCORES",
        |f| decode::bulk_bytes(f, "VSIM element"),
        |f| decode::float_f32(f, "VSIM distance"),
    )?;
    Ok(pairs
        .into_iter()
        .map(|(element, distance)| SimResult { element, distance })
        .collect())
}

fn vget_vector(frame: Frame) -> Result<Option<Vec<f32>>, ClientError> {
    match frame {
        Frame::Array(elems) => elems
            .into_iter()
            .map(|e| decode::float_f32(e, "VGET vector component"))
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        Frame::Null => Ok(None),
        Frame::Error(e) => Err(ClientError::Server(e)),
        other => Err(ClientError::Protocol(format!(
            "expected array or null for VGET, got {other:?}"
        ))),
    }
}

fn vinfo_pairs(frame: Frame) -> Result<Vec<(Bytes, Bytes)>, ClientError> {
    decode::decode_pairs(
        frame,
        "VINFO",
        |k| match k {
            Frame::Bulk(b) => Ok(b),
            Frame::Simple(s) => Ok(Bytes::from(s)),
            other => Err(ClientError::Protocol(format!(
                "expected bulk/simple key in VINFO, got {other:?}"
            ))),
        },
        |v| match v {
            Frame::Bulk(b) => Ok(b),
            Frame::Integer(n) => Ok(Bytes::from(n.to_string())),
            other => Err(ClientError::Protocol(format!(
                "expected bulk/integer value in VINFO, got {other:?}"
            ))),
        },
    )
}

fn build_vadd_batch_frame(key: &str, entries: &[(&str, &[f32])]) -> Result<Frame, ClientError> {
    let Some((_, first)) = entries.first() else {
        return Err(ClientError::InvalidArgument(
            "vadd_batch requires at least one entry".into(),
        ));
    };
    let dim = first.len();
    if dim == 0 {
        return Err(ClientError::InvalidArgument(
            "vadd_batch vectors must be non-empty".into(),
        ));
    }
    for (idx, (element, vector)) in entries.iter().enumerate() {
        if vector.len() != dim {
            return Err(ClientError::InvalidArgument(format!(
                "vadd_batch entry {idx} ({element:?}) has length {}, expected {dim}",
                vector.len()
            )));
        }
    }

    // Header has 4 elements (VADD_BATCH, key, DIM, dim), plus (1 + dim) per entry.
    let extra = 3 + entries.len().saturating_mul(1 + dim);
    Ok(Cmd::with_capacity(b"VADD_BATCH", extra)
        .arg(key)
        .static_arg(b"DIM")
        .display_arg(dim)
        .vector_entries(entries, dim)
        .build())
}

impl Client {
    /// Adds `element` with `vector` to the vector set at `key`. Returns `true`
    /// if the element was newly inserted, `false` if it already existed and
    /// was updated.
    pub async fn vadd(
        &mut self,
        key: &str,
        element: &str,
        vector: &[f32],
    ) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"VADD", 2 + vector.len())
            .arg(key)
            .arg(element)
            .f32_slice(vector)
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }

    /// Adds multiple `(element, vector)` entries in a single round-trip.
    /// Returns the number of newly inserted vectors (updates do not count).
    ///
    /// Dimensionality is inferred from the first entry; returns
    /// [`ClientError::InvalidArgument`] if vectors are empty or have mismatched
    /// lengths. Returns `Ok(0)` immediately when `entries` is empty.
    pub async fn vadd_batch(
        &mut self,
        key: &str,
        entries: &[(&str, &[f32])],
    ) -> Result<i64, ClientError> {
        if entries.is_empty() {
            return Ok(0);
        }
        let cmd = build_vadd_batch_frame(key, entries)?;
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Searches the vector set at `key` for the `count` nearest neighbors of
    /// `query`. Returns results sorted by distance (closest first).
    pub async fn vsim(
        &mut self,
        key: &str,
        query: &[f32],
        count: u32,
    ) -> Result<Vec<SimResult>, ClientError> {
        // VSIM key <query...> COUNT <count> WITHSCORES
        let cmd = Cmd::with_capacity(b"VSIM", 4 + query.len())
            .arg(key)
            .f32_slice(query)
            .static_arg(b"COUNT")
            .display_arg(count)
            .static_arg(b"WITHSCORES")
            .build();
        vsim_results(self.send_frame(cmd).await?)
    }

    /// Removes `element` from the vector set at `key`. Returns `true` if the
    /// element was removed.
    pub async fn vrem(&mut self, key: &str, element: &str) -> Result<bool, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"VREM", key, element))
            .await?;
        decode::bool_flag(frame)
    }

    /// Returns the raw vector stored for `element` in the vector set at `key`,
    /// or `None` if not found.
    pub async fn vget(
        &mut self,
        key: &str,
        element: &str,
    ) -> Result<Option<Vec<f32>>, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"VGET", key, element))
            .await?;
        vget_vector(frame)
    }

    /// Returns the number of vectors in the vector set at `key`.
    pub async fn vcard(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"VCARD", key)).await?;
        decode::integer(frame)
    }

    /// Returns the dimensionality of vectors in the set at `key`.
    pub async fn vdim(&mut self, key: &str) -> Result<i64, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"VDIM", key)).await?;
        decode::integer(frame)
    }

    /// Returns metadata about the vector set at `key` as key-value pairs.
    pub async fn vinfo(&mut self, key: &str) -> Result<Vec<(Bytes, Bytes)>, ClientError> {
        let frame = self.send_frame(frame_builder::cmd2(b"VINFO", key)).await?;
        vinfo_pairs(frame)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ember_protocol::types::Frame;

    use super::{build_vadd_batch_frame, vget_vector, vinfo_pairs, vsim_results, SimResult};
    use crate::connection::ClientError;

    fn bulk(b: &[u8]) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(b))
    }

    #[test]
    fn vsim_results_decodes_pairs_and_rejects_odd_arrays() {
        let f = Frame::Array(vec![
            bulk(b"doc-1"),
            bulk(b"0.25"),
            bulk(b"doc-2"),
            bulk(b"1.5"),
        ]);
        let res = vsim_results(f).unwrap();
        assert_eq!(
            res,
            vec![
                SimResult {
                    element: Bytes::from_static(b"doc-1"),
                    distance: 0.25,
                },
                SimResult {
                    element: Bytes::from_static(b"doc-2"),
                    distance: 1.5,
                },
            ]
        );
        assert!(vsim_results(Frame::Null).unwrap().is_empty());
        assert!(matches!(
            vsim_results(Frame::Array(vec![bulk(b"orphan")])),
            Err(ClientError::Protocol(_))
        ));
    }

    #[test]
    fn vget_and_vinfo_decoders() {
        let vec = vget_vector(Frame::Array(vec![bulk(b"0.5"), bulk(b"-1.25")])).unwrap();
        assert_eq!(vec, Some(vec![0.5_f32, -1.25_f32]));
        assert_eq!(vget_vector(Frame::Null).unwrap(), None);

        let info = vinfo_pairs(Frame::Array(vec![
            Frame::Simple("dim".into()),
            Frame::Integer(128),
            bulk(b"metric"),
            bulk(b"cosine"),
        ]))
        .unwrap();
        assert_eq!(
            info,
            vec![
                (Bytes::from_static(b"dim"), Bytes::from_static(b"128")),
                (Bytes::from_static(b"metric"), Bytes::from_static(b"cosine")),
            ]
        );
    }

    #[test]
    fn vadd_batch_validates_dimensions_and_builds_exact_frame() {
        let entries: &[(&str, &[f32])] = &[("a", &[1.0, 2.0]), ("b", &[3.0, 4.0])];
        let frame = build_vadd_batch_frame("vecs", entries).unwrap();
        assert_eq!(
            frame,
            Frame::Array(vec![
                bulk(b"VADD_BATCH"),
                bulk(b"vecs"),
                bulk(b"DIM"),
                bulk(b"2"),
                bulk(b"a"),
                bulk(b"1"),
                bulk(b"2"),
                bulk(b"b"),
                bulk(b"3"),
                bulk(b"4"),
            ])
        );

        let mismatched: &[(&str, &[f32])] = &[("a", &[1.0, 2.0]), ("b", &[3.0])];
        assert!(matches!(
            build_vadd_batch_frame("vecs", mismatched),
            Err(ClientError::InvalidArgument(_))
        ));

        let empty_vec: &[(&str, &[f32])] = &[("a", &[])];
        assert!(matches!(
            build_vadd_batch_frame("vecs", empty_vec),
            Err(ClientError::InvalidArgument(_))
        ));
    }
}
