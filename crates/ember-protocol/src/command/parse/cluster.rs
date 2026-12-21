//! Parsers for cluster commands.

use crate::command::{Command, MigrateAuth};
use crate::error::ProtocolError;
use crate::slots::SLOT_COUNT;
use crate::types::Frame;

use super::{
    extract_string, parse_key_only, parse_no_args, parse_u64, uppercase_arg, wrong_arity,
    MAX_KEYWORD_LEN,
};

pub(super) fn parse_cluster(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("CLUSTER"));
    };

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let subcommand = uppercase_arg(subcmd_frame, &mut kw)?;
    match subcommand {
        "INFO" => parse_no_args("CLUSTER INFO", rest, Command::ClusterInfo),
        "NODES" => parse_no_args("CLUSTER NODES", rest, Command::ClusterNodes),
        "SLOTS" => parse_no_args("CLUSTER SLOTS", rest, Command::ClusterSlots),
        "MYID" => parse_no_args("CLUSTER MYID", rest, Command::ClusterMyId),
        "KEYSLOT" => parse_key_only("CLUSTER KEYSLOT", rest, |key| Command::ClusterKeySlot {
            key,
        }),
        "FORGET" => parse_key_only("CLUSTER FORGET", rest, |node_id| Command::ClusterForget {
            node_id,
        }),
        "REPLICATE" => parse_key_only("CLUSTER REPLICATE", rest, |node_id| {
            Command::ClusterReplicate { node_id }
        }),
        "REPLICAS" => parse_key_only("CLUSTER REPLICAS", rest, |node_id| {
            Command::ClusterReplicas { node_id }
        }),
        "SETSLOT" => parse_cluster_setslot(rest),
        "MEET" => {
            if rest.len() != 2 {
                return Err(wrong_arity("CLUSTER MEET"));
            }
            let ip = extract_string(&rest[0])?;
            let p = parse_u64(&rest[1], "CLUSTER MEET")?;
            let port = u16::try_from(p)
                .map_err(|_| ProtocolError::InvalidCommandFrame("invalid port number".into()))?;
            Ok(Command::ClusterMeet { ip, port })
        }
        "ADDSLOTS" => {
            if rest.is_empty() {
                return Err(wrong_arity("CLUSTER ADDSLOTS"));
            }
            Ok(Command::ClusterAddSlots {
                slots: parse_slot_list(rest)?,
            })
        }
        "ADDSLOTSRANGE" => {
            // Arguments are pairs: start1 end1 [start2 end2 ...]
            if rest.is_empty() || !rest.len().is_multiple_of(2) {
                return Err(wrong_arity("CLUSTER ADDSLOTSRANGE"));
            }
            let mut ranges = Vec::with_capacity(rest.len() / 2);
            // The ranges expand to one entry per slot, so more slots than
            // exist means a range repeats.
            let mut total = 0usize;
            for [start_frame, end_frame] in rest.as_chunks::<2>().0 {
                let start = parse_slot(start_frame)?;
                let end = parse_slot(end_frame)?;
                if start > end {
                    return Err(ProtocolError::InvalidCommandFrame(
                        "invalid slot range: start must be <= end".into(),
                    ));
                }
                total += usize::from(end - start) + 1;
                if total > usize::from(SLOT_COUNT) {
                    return Err(ProtocolError::InvalidCommandFrame(
                        "slot ranges overlap".into(),
                    ));
                }
                ranges.push((start, end));
            }
            Ok(Command::ClusterAddSlotsRange { ranges })
        }
        "DELSLOTS" => {
            if rest.is_empty() {
                return Err(wrong_arity("CLUSTER DELSLOTS"));
            }
            Ok(Command::ClusterDelSlots {
                slots: parse_slot_list(rest)?,
            })
        }
        "FAILOVER" => {
            let mut force = false;
            let mut takeover = false;
            for arg in rest {
                let mut kw2 = [0u8; MAX_KEYWORD_LEN];
                let opt = uppercase_arg(arg, &mut kw2)?;
                match opt {
                    "FORCE" => force = true,
                    "TAKEOVER" => takeover = true,
                    _ => {
                        return Err(ProtocolError::InvalidCommandFrame(format!(
                            "unknown CLUSTER FAILOVER option '{opt}'"
                        )));
                    }
                }
            }
            Ok(Command::ClusterFailover { force, takeover })
        }
        "COUNTKEYSINSLOT" => {
            if rest.len() != 1 {
                return Err(wrong_arity("CLUSTER COUNTKEYSINSLOT"));
            }
            let slot = parse_slot(&rest[0])?;
            Ok(Command::ClusterCountKeysInSlot { slot })
        }
        "GETKEYSINSLOT" => {
            if rest.len() != 2 {
                return Err(wrong_arity("CLUSTER GETKEYSINSLOT"));
            }
            let slot = parse_slot(&rest[0])?;
            let c = parse_u64(&rest[1], "CLUSTER GETKEYSINSLOT")?;
            let count = u32::try_from(c)
                .map_err(|_| ProtocolError::InvalidCommandFrame("invalid count".into()))?;
            Ok(Command::ClusterGetKeysInSlot { slot, count })
        }
        _ => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown CLUSTER subcommand '{subcommand}'"
        ))),
    }
}

/// Parses a hash slot number, 0 to 16383.
fn parse_slot(arg: &Frame) -> Result<u16, ProtocolError> {
    let n = parse_u64(arg, "CLUSTER")?;
    u16::try_from(n)
        .ok()
        .filter(|&slot| slot < SLOT_COUNT)
        .ok_or_else(|| {
            ProtocolError::InvalidCommandFrame(format!("invalid slot {n}: must be 0-16383"))
        })
}

fn parse_slot_list(args: &[Frame]) -> Result<Vec<u16>, ProtocolError> {
    args.iter().map(parse_slot).collect()
}

fn parse_cluster_setslot(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.len() < 2 {
        return Err(wrong_arity("CLUSTER SETSLOT"));
    }

    let slot = parse_slot(&args[0])?;

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let action = uppercase_arg(&args[1], &mut kw)?;
    match action {
        "IMPORTING" => parse_key_only("CLUSTER SETSLOT IMPORTING", &args[2..], |node_id| {
            Command::ClusterSetSlotImporting { slot, node_id }
        }),
        "MIGRATING" => parse_key_only("CLUSTER SETSLOT MIGRATING", &args[2..], |node_id| {
            Command::ClusterSetSlotMigrating { slot, node_id }
        }),
        "NODE" => parse_key_only("CLUSTER SETSLOT NODE", &args[2..], |node_id| {
            Command::ClusterSetSlotNode { slot, node_id }
        }),
        "STABLE" => parse_no_args(
            "CLUSTER SETSLOT STABLE",
            &args[2..],
            Command::ClusterSetSlotStable { slot },
        ),
        _ => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown CLUSTER SETSLOT action '{action}'"
        ))),
    }
}

pub(super) fn parse_migrate(args: &[Frame]) -> Result<Command, ProtocolError> {
    // MIGRATE host port key db timeout [COPY] [REPLACE]
    //         [AUTH password | AUTH2 username password]
    if args.len() < 5 {
        return Err(wrong_arity("MIGRATE"));
    }

    let host = extract_string(&args[0])?;
    let p = parse_u64(&args[1], "MIGRATE")?;
    let port = u16::try_from(p)
        .map_err(|_| ProtocolError::InvalidCommandFrame("invalid port number".into()))?;
    let key = extract_string(&args[2])?;
    let d = parse_u64(&args[3], "MIGRATE")?;
    let db = u32::try_from(d)
        .map_err(|_| ProtocolError::InvalidCommandFrame("invalid db number".into()))?;
    let timeout_ms = parse_u64(&args[4], "MIGRATE")?;

    let mut copy = false;
    let mut replace = false;
    let mut auth = None;

    let mut rest = args[5..].iter();
    while let Some(arg) = rest.next() {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let opt = uppercase_arg(arg, &mut kw)?;
        let mut next = || {
            rest.next()
                .ok_or_else(|| wrong_arity("MIGRATE"))
                .and_then(extract_string)
        };
        match opt {
            "COPY" => copy = true,
            "REPLACE" => replace = true,
            "AUTH" => {
                auth = Some(MigrateAuth {
                    username: None,
                    password: next()?,
                });
            }
            "AUTH2" => {
                auth = Some(MigrateAuth {
                    username: Some(next()?),
                    password: next()?,
                });
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame(format!(
                    "unknown MIGRATE option '{opt}'"
                )));
            }
        }
    }

    Ok(Command::Migrate {
        host,
        port,
        key,
        db,
        timeout_ms,
        copy,
        replace,
        auth,
    })
}
