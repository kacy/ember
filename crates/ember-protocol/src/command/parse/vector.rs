//! Parsers for vector commands.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{
    extract_raw_bytes, extract_string, parse_f32, parse_u64, uppercase_arg, wrong_arity,
    MAX_KEYWORD_LEN,
};

/// Maximum number of dimensions in a vector. 65,536 is generous for any
/// real-world embedding model (OpenAI: 1536, Cohere: 4096) while preventing
/// memory abuse from absurdly large vectors.
const MAX_VECTOR_DIMS: usize = 65_536;

/// Maximum value for HNSW connectivity (M) and expansion parameters.
/// Values above 1024 give no practical benefit and waste memory.
const MAX_HNSW_PARAM: u64 = 1024;

/// Maximum number of results for VSIM. 10,000 is generous for any practical
/// similarity search while preventing OOM from unbounded result allocation.
const MAX_VSIM_COUNT: u64 = 10_000;

/// Maximum search beam width for VSIM. Same cap as MAX_HNSW_PARAM —
/// larger values cause worst-case O(n) graph traversal with no accuracy gain.
const MAX_VSIM_EF: u64 = MAX_HNSW_PARAM;

/// Maximum number of vectors in a single VADD_BATCH command. 10,000 keeps
/// per-command latency bounded while still being large enough to amortize
/// round-trip overhead for bulk inserts.
const MAX_VADD_BATCH_SIZE: usize = 10_000;

/// Parses METRIC / QUANT / M / EF flags from a slice of command arguments.
///
/// Returns `(metric, quantization, connectivity, expansion_add)`.
/// `cmd` is used in error messages (e.g., "VADD" or "VADD_BATCH").
fn parse_vector_flags(
    args: &[Frame],
    cmd: &'static str,
) -> Result<(u8, u8, u32, u32), ProtocolError> {
    let mut metric: u8 = 0; // cosine default
    let mut quantization: u8 = 0; // f32 default
    let mut connectivity: u32 = 16;
    let mut expansion_add: u32 = 64;
    let mut idx = 0;

    while idx < args.len() {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let flag = uppercase_arg(&args[idx], &mut kw)?;
        match flag {
            "METRIC" | "QUANT" | "M" | "EF" => {}
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "{cmd}: unexpected argument '{flag}'"
                )));
            }
        }
        idx += 1;
        let val_frame = args.get(idx).ok_or_else(|| {
            ProtocolError::InvalidCommandFrame(format!("{cmd}: {flag} requires a value"))
        })?;
        match flag {
            "METRIC" => {
                let mut kw2 = [0u8; MAX_KEYWORD_LEN];
                let val = uppercase_arg(val_frame, &mut kw2)?;
                metric = match val {
                    "COSINE" => 0,
                    "L2" => 1,
                    "IP" => 2,
                    _ => {
                        return Err(ProtocolError::InvalidCommandFrame(format!(
                            "{cmd}: unknown metric '{val}'"
                        )));
                    }
                };
            }
            "QUANT" => {
                let mut kw2 = [0u8; MAX_KEYWORD_LEN];
                let val = uppercase_arg(val_frame, &mut kw2)?;
                quantization = match val {
                    "F32" => 0,
                    "F16" => 1,
                    "I8" | "Q8" => 2,
                    _ => {
                        return Err(ProtocolError::InvalidCommandFrame(format!(
                            "{cmd}: unknown quantization '{val}'"
                        )));
                    }
                };
            }
            "M" => {
                let m = parse_u64(val_frame, cmd)?;
                if m > MAX_HNSW_PARAM {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "{cmd}: M value {m} exceeds max {MAX_HNSW_PARAM}"
                    )));
                }
                connectivity = m as u32;
            }
            "EF" => {
                let ef = parse_u64(val_frame, cmd)?;
                if ef > MAX_HNSW_PARAM {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "{cmd}: EF value {ef} exceeds max {MAX_HNSW_PARAM}"
                    )));
                }
                expansion_add = ef as u32;
            }
            _ => unreachable!(),
        }
        idx += 1;
    }

    Ok((metric, quantization, connectivity, expansion_add))
}

/// Parses leading finite `f32` vector components from `args` until a non-float
/// option keyword is reached. Returns `(values, consumed)`.
fn parse_float_vector(
    args: &[Frame],
    cmd: &'static str,
    label: &str,
) -> Result<(Vec<f32>, usize), ProtocolError> {
    let mut values = Vec::new();
    let mut idx = 0;

    while idx < args.len() {
        if values.len() >= MAX_VECTOR_DIMS {
            return Err(ProtocolError::InvalidCommandFrame(format!(
                "{cmd}: {label} exceeds {MAX_VECTOR_DIMS} dimensions"
            )));
        }
        let bytes = extract_raw_bytes(&args[idx])?;
        let s = std::str::from_utf8(bytes).map_err(|_| {
            ProtocolError::InvalidCommandFrame("argument is not valid utf-8".into())
        })?;
        let Ok(v) = s.parse::<f32>() else {
            break;
        };
        if !v.is_finite() {
            return Err(ProtocolError::InvalidCommandFrame(format!(
                "{cmd}: {label} components must be finite (no NaN/infinity)"
            )));
        }
        values.push(v);
        idx += 1;
    }

    if values.is_empty() {
        return Err(ProtocolError::InvalidCommandFrame(format!(
            "{cmd}: at least one {label} dimension required"
        )));
    }

    Ok((values, idx))
}

/// VADD key element f32 [f32 ...] [METRIC COSINE|L2|IP] [QUANT F32|F16|I8] [M n] [EF n]
pub(super) fn parse_vadd(args: &[Frame]) -> Result<Command, ProtocolError> {
    // minimum: key + element + at least one float
    if args.len() < 3 {
        return Err(wrong_arity("VADD"));
    }

    let key = extract_string(&args[0])?;
    let element = extract_string(&args[1])?;
    let (vector, consumed) = parse_float_vector(&args[2..], "VADD", "vector")?;
    let (metric, quantization, connectivity, expansion_add) =
        parse_vector_flags(&args[2 + consumed..], "VADD")?;

    Ok(Command::VAdd {
        key,
        element,
        vector,
        metric,
        quantization,
        connectivity,
        expansion_add,
    })
}

/// Whether `arg` is one of the option keywords that end a vector command.
fn is_vector_flag(arg: &Frame) -> bool {
    let mut kw = [0u8; MAX_KEYWORD_LEN];
    matches!(
        uppercase_arg(arg, &mut kw),
        Ok("METRIC" | "QUANT" | "M" | "EF")
    )
}

/// VADD_BATCH key DIM n [BINARY] element1 f32...|<blob> element2 f32...|<blob>
/// [METRIC COSINE|L2|IP] [QUANT F32|F16|I8] [M n] [EF n]
///
/// When BINARY is specified, each vector is a single bulk string of `dim * 4`
/// raw little-endian f32 bytes instead of `dim` separate text arguments.
/// This eliminates string serialization overhead on both client and server.
pub(super) fn parse_vadd_batch(args: &[Frame]) -> Result<Command, ProtocolError> {
    // minimum: key + DIM + n (even an empty batch needs the DIM declaration)
    if args.len() < 3 {
        return Err(wrong_arity("VADD_BATCH"));
    }

    let key = extract_string(&args[0])?;

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    if uppercase_arg(&args[1], &mut kw)? != "DIM" {
        return Err(ProtocolError::InvalidCommandFrame(
            "VADD_BATCH: expected DIM keyword".into(),
        ));
    }

    let dim_u64 = parse_u64(&args[2], "VADD_BATCH")?;
    if dim_u64 == 0 {
        return Err(ProtocolError::InvalidCommandFrame(
            "VADD_BATCH: DIM must be at least 1".into(),
        ));
    }
    if dim_u64 > MAX_VECTOR_DIMS as u64 {
        return Err(ProtocolError::InvalidCommandFrame(format!(
            "VADD_BATCH: DIM {dim_u64} exceeds max {MAX_VECTOR_DIMS}"
        )));
    }
    let dim = dim_u64 as usize;

    let mut idx = 3;
    let binary_mode = args.get(idx).is_some_and(|arg| {
        let mut kw2 = [0u8; MAX_KEYWORD_LEN];
        matches!(uppercase_arg(arg, &mut kw2), Ok("BINARY"))
    });
    if binary_mode {
        idx += 1;
    }

    let mut entries: Vec<(String, Vec<f32>)> = Vec::new();

    if binary_mode {
        // Binary mode: each entry is element_name + single blob of dim * 4 bytes.
        let blob_len = dim * 4;

        while idx + 2 <= args.len() {
            // Peek: if the second arg isn't exactly blob_len bytes, we've
            // hit the flags section (flags are short text strings).
            let blob_bytes = extract_raw_bytes(&args[idx + 1])?;
            if blob_bytes.len() != blob_len {
                break;
            }

            let element = extract_string(&args[idx])?;
            let vector = bytes_to_f32_vec(blob_bytes, dim)?;
            idx += 2;

            entries.push((element, vector));

            if entries.len() >= MAX_VADD_BATCH_SIZE {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "VADD_BATCH: batch size exceeds max {MAX_VADD_BATCH_SIZE}"
                )));
            }
        }
    } else {
        // Text mode: each entry is element_name followed by exactly `dim`
        // floats. The options come last as keyword/value pairs; scan from the
        // end since with dim == 1 an option such as `M 16` would otherwise
        // look like an element and its single float.
        let entry_len = 1 + dim;
        let mut flags_start = args.len();
        while flags_start >= idx + 2 && is_vector_flag(&args[flags_start - 2]) {
            flags_start -= 2;
        }
        // An element named like an option, such as "m", leaves a count of
        // entry arguments that doesn't divide evenly: give pairs back to
        // the entries until it does.
        while !(flags_start - idx).is_multiple_of(entry_len) && flags_start < args.len() {
            flags_start += 2;
        }

        while idx < flags_start {
            if idx + entry_len > flags_start {
                return Err(ProtocolError::InvalidCommandFrame(
                    "VADD_BATCH: each element needs exactly DIM floats".into(),
                ));
            }

            let element = extract_string(&args[idx])?;
            idx += 1;

            let mut vector = Vec::with_capacity(dim);
            for _ in 0..dim {
                vector.push(parse_f32(&args[idx], "VADD_BATCH")?);
                idx += 1;
            }

            entries.push((element, vector));

            if entries.len() >= MAX_VADD_BATCH_SIZE {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "VADD_BATCH: batch size exceeds max {MAX_VADD_BATCH_SIZE}"
                )));
            }
        }
    }

    let (metric, quantization, connectivity, expansion_add) =
        parse_vector_flags(&args[idx..], "VADD_BATCH")?;

    Ok(Command::VAddBatch {
        key,
        entries,
        dim,
        metric,
        quantization,
        connectivity,
        expansion_add,
    })
}

/// Converts a raw byte buffer of little-endian f32s into a `Vec<f32>`.
///
/// Validates that all values are finite (no NaN/infinity). The buffer
/// must be exactly `dim * 4` bytes.
fn bytes_to_f32_vec(data: &[u8], dim: usize) -> Result<Vec<f32>, ProtocolError> {
    debug_assert_eq!(data.len(), dim * 4);

    let mut vector = Vec::with_capacity(dim);
    for &chunk in data.as_chunks::<4>().0 {
        let v = f32::from_le_bytes(chunk);
        if !v.is_finite() {
            return Err(ProtocolError::InvalidCommandFrame(
                "VADD_BATCH BINARY: vector contains non-finite value (NaN/infinity)".into(),
            ));
        }
        vector.push(v);
    }
    Ok(vector)
}

/// VSIM key f32 [f32 ...] COUNT k [EF n] [WITHSCORES]
pub(super) fn parse_vsim(args: &[Frame]) -> Result<Command, ProtocolError> {
    // minimum: key + at least one float + COUNT + k
    if args.len() < 4 {
        return Err(wrong_arity("VSIM"));
    }

    let key = extract_string(&args[0])?;
    let (query, consumed) = parse_float_vector(&args[1..], "VSIM", "query")?;

    let mut count: Option<usize> = None;
    let mut ef_search: usize = 0;
    let mut with_scores = false;
    let mut idx = 1 + consumed;

    while idx < args.len() {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let flag = uppercase_arg(&args[idx], &mut kw)?;
        match flag {
            "COUNT" => {
                idx += 1;
                let val = args.get(idx).ok_or_else(|| {
                    ProtocolError::InvalidCommandFrame("VSIM: COUNT requires a value".into())
                })?;
                let c = parse_u64(val, "VSIM")?;
                if c > MAX_VSIM_COUNT {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "VSIM: COUNT {c} exceeds max {MAX_VSIM_COUNT}"
                    )));
                }
                count = Some(c as usize);
                idx += 1;
            }
            "EF" => {
                idx += 1;
                let val = args.get(idx).ok_or_else(|| {
                    ProtocolError::InvalidCommandFrame("VSIM: EF requires a value".into())
                })?;
                let ef = parse_u64(val, "VSIM")?;
                if ef > MAX_VSIM_EF {
                    return Err(ProtocolError::InvalidCommandFrame(format!(
                        "VSIM: EF {ef} exceeds max {MAX_VSIM_EF}"
                    )));
                }
                ef_search = ef as usize;
                idx += 1;
            }
            "WITHSCORES" => {
                with_scores = true;
                idx += 1;
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "VSIM: unexpected argument '{flag}'"
                )));
            }
        }
    }

    let count = count
        .ok_or_else(|| ProtocolError::InvalidCommandFrame("VSIM: COUNT is required".into()))?;

    Ok(Command::VSim {
        key,
        query,
        count,
        ef_search,
        with_scores,
    })
}
