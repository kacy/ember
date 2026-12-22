//! Parsers for pub/sub commands.

use crate::command::Command;
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{extract_string, extract_strings, wrong_arity, Keyword};

pub(super) fn parse_pubsub(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("PUBSUB"));
    };

    let kw = Keyword::from_frame(subcmd_frame)?;
    match kw.as_str() {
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
