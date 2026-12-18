//! Parsers for pub/sub commands.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{extract_string, extract_strings, uppercase_arg, wrong_arity, MAX_KEYWORD_LEN};

pub(super) fn parse_pubsub(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("PUBSUB"));
    };

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let subcmd = uppercase_arg(subcmd_frame, &mut kw)?;
    match subcmd {
        "CHANNELS" => {
            let pattern = rest.first().map(extract_string).transpose()?;
            Ok(Command::PubSubChannels { pattern })
        }
        "NUMSUB" => Ok(Command::PubSubNumSub {
            channels: extract_strings(rest)?,
        }),
        "NUMPAT" => Ok(Command::PubSubNumPat),
        other => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown PUBSUB subcommand '{other}'"
        ))),
    }
}
