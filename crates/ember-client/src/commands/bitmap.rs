//! Bitmap commands (`GETBIT`, `SETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`).

use crate::commands::{BitOp, BitUnit};
use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};

fn bit_arg(bit: bool) -> &'static [u8] {
    if bit {
        b"1"
    } else {
        b"0"
    }
}

impl Client {
    /// Returns the bit at `offset` in the string stored at `key` (`false` for
    /// 0 or missing keys, `true` for 1).
    pub async fn getbit(&mut self, key: &str, offset: u64) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"GETBIT", 2)
            .arg(key)
            .display_arg(offset)
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }

    /// Sets (`true`) or clears (`false`) the bit at `offset`. Returns the
    /// previous bit value.
    pub async fn setbit(
        &mut self,
        key: &str,
        offset: u64,
        value: bool,
    ) -> Result<bool, ClientError> {
        let cmd = Cmd::with_capacity(b"SETBIT", 3)
            .arg(key)
            .display_arg(offset)
            .static_arg(bit_arg(value))
            .build();
        decode::bool_flag(self.send_frame(cmd).await?)
    }

    /// Counts set bits in the string at `key`, optionally constrained to
    /// `(start, end, unit)`.
    pub async fn bitcount(
        &mut self,
        key: &str,
        range: Option<(i64, i64, BitUnit)>,
    ) -> Result<i64, ClientError> {
        let cmd = match range {
            Some((start, end, unit)) => Cmd::with_capacity(b"BITCOUNT", 4)
                .arg(key)
                .display_arg(start)
                .display_arg(end)
                .static_arg(unit.as_bytes())
                .build(),
            None => frame_builder::cmd2(b"BITCOUNT", key),
        };
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Finds the first set (`true`) or clear (`false`) bit in the string at
    /// `key`, optionally constrained to `(start, end, unit)`.
    ///
    /// Returns `-1` when no matching bit is found.
    pub async fn bitpos(
        &mut self,
        key: &str,
        bit: bool,
        range: Option<(i64, i64, BitUnit)>,
    ) -> Result<i64, ClientError> {
        let cmd = match range {
            Some((start, end, unit)) => Cmd::with_capacity(b"BITPOS", 5)
                .arg(key)
                .static_arg(bit_arg(bit))
                .display_arg(start)
                .display_arg(end)
                .static_arg(unit.as_bytes())
                .build(),
            None => Cmd::with_capacity(b"BITPOS", 2)
                .arg(key)
                .static_arg(bit_arg(bit))
                .build(),
        };
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Performs a bitwise operation (`op`) across `keys`, storing the result
    /// at `dest`. Returns the byte length of the resulting string.
    pub async fn bitop(
        &mut self,
        op: BitOp,
        dest: &str,
        keys: &[&str],
    ) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"BITOP", 2 + keys.len())
            .static_arg(op.as_bytes())
            .arg(dest)
            .args(keys)
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }
}
