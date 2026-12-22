//! HyperLogLog command parsers: `PFADD`, `PFMERGE`.
//!
//! `PFCOUNT` uses the shared `parse_keys_nonempty` combinator in `table.rs`.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{extract_bytes_vec, extract_string, extract_strings, wrong_arity};

/// Parses `PFADD key [element [element ...]]`.
///
/// Zero elements is valid (creates an empty HyperLogLog if `key` does not exist).
pub(super) fn parse_pfadd(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((key_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("PFADD"));
    };
    let key = extract_string(key_frame)?;
    let elements = extract_bytes_vec(rest)?;
    Ok(Command::PfAdd { key, elements })
}

/// Parses `PFMERGE destkey [sourcekey ...]`.
///
/// Zero source keys is valid (creates an empty HyperLogLog at `destkey` if
/// absent, or leaves an existing HyperLogLog untouched).
pub(super) fn parse_pfmerge(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((dest_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("PFMERGE"));
    };
    let dest = extract_string(dest_frame)?;
    let sources = extract_strings(rest)?;
    Ok(Command::PfMerge { dest, sources })
}
