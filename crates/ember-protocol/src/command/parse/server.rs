//! Parsers for server, connection, and ACL commands.

use crate::command::{ClientKillTarget, ClientType, Command};
use crate::error::ProtocolError;
use crate::types::Frame;

use super::{
    extract_bytes, extract_raw_bytes, extract_string, extract_strings, parse_key_only,
    parse_no_args, parse_u64, parse_usize, uppercase_arg, wrong_arity, MAX_KEYWORD_LEN,
};

/// Longest name CLIENT SETNAME accepts.
const MAX_CLIENT_NAME_LEN: usize = 1024;

pub(super) fn parse_ping(args: &[Frame]) -> Result<Command, ProtocolError> {
    match args {
        [] => Ok(Command::Ping(None)),
        [msg] => Ok(Command::Ping(Some(extract_bytes(msg)?))),
        _ => Err(wrong_arity("PING")),
    }
}

pub(super) fn parse_echo(args: &[Frame]) -> Result<Command, ProtocolError> {
    let [msg] = args else {
        return Err(wrong_arity("ECHO"));
    };
    Ok(Command::Echo(extract_bytes(msg)?))
}

pub(super) fn parse_info(args: &[Frame]) -> Result<Command, ProtocolError> {
    match args {
        [] => Ok(Command::Info { section: None }),
        [section] => Ok(Command::Info {
            section: Some(extract_string(section)?),
        }),
        _ => Err(wrong_arity("INFO")),
    }
}

/// FLUSHDB / FLUSHALL: `[ASYNC]`.
pub(super) fn parse_flush(
    args: &[Frame],
    cmd: &'static str,
    make: impl FnOnce(bool) -> Command,
) -> Result<Command, ProtocolError> {
    let async_mode = match args {
        [] => false,
        [arg] if extract_raw_bytes(arg)?.eq_ignore_ascii_case(b"ASYNC") => true,
        _ => return Err(wrong_arity(cmd)),
    };
    Ok(make(async_mode))
}

pub(super) fn parse_memory_cmd(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("memory"));
    };
    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let subcommand = uppercase_arg(subcmd_frame, &mut kw)?;
    if subcommand == "USAGE" {
        let Some(key_frame) = rest.first() else {
            return Err(wrong_arity("MEMORY USAGE"));
        };
        let key = extract_string(key_frame)?;
        // Accept but ignore SAMPLES count; the size estimate is exact, not sampled.
        Ok(Command::MemoryUsage { key })
    } else {
        Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown subcommand '{subcommand}' for 'memory' command"
        )))
    }
}

pub(super) fn parse_acl(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("ACL"));
    };

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let subcmd = uppercase_arg(subcmd_frame, &mut kw)?;
    match subcmd {
        "WHOAMI" => parse_no_args("ACL|WHOAMI", rest, Command::AclWhoAmI),
        "LIST" => parse_no_args("ACL|LIST", rest, Command::AclList),
        "USERS" => parse_no_args("ACL|USERS", rest, Command::AclUsers),
        "GETUSER" => parse_key_only("ACL|GETUSER", rest, |username| Command::AclGetUser {
            username,
        }),
        "DELUSER" => {
            if rest.is_empty() {
                return Err(wrong_arity("ACL|DELUSER"));
            }
            Ok(Command::AclDelUser {
                usernames: extract_strings(rest)?,
            })
        }
        "SETUSER" => {
            let Some((user_frame, rule_frames)) = rest.split_first() else {
                return Err(wrong_arity("ACL|SETUSER"));
            };
            let username = extract_string(user_frame)?;
            let rules = extract_strings(rule_frames)?;
            Ok(Command::AclSetUser { username, rules })
        }
        "CAT" => match rest {
            [] => Ok(Command::AclCat { category: None }),
            [cat] => Ok(Command::AclCat {
                category: Some(extract_string(cat)?),
            }),
            _ => Err(wrong_arity("ACL|CAT")),
        },
        "LOG" => match rest {
            [] => Ok(Command::AclLog {
                count: None,
                reset: false,
            }),
            [arg] => {
                if extract_raw_bytes(arg)?.eq_ignore_ascii_case(b"RESET") {
                    Ok(Command::AclLog {
                        count: None,
                        reset: true,
                    })
                } else {
                    let count = parse_usize(arg, "ACL|LOG")?;
                    Ok(Command::AclLog {
                        count: Some(count),
                        reset: false,
                    })
                }
            }
            _ => Err(wrong_arity("ACL|LOG")),
        },
        "SAVE" => parse_no_args("ACL|SAVE", rest, Command::AclSave),
        "LOAD" => parse_no_args("ACL|LOAD", rest, Command::AclLoad),
        other => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown ACL subcommand '{other}'"
        ))),
    }
}

pub(super) fn parse_config(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("CONFIG"));
    };

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let subcmd = uppercase_arg(subcmd_frame, &mut kw)?;
    match subcmd {
        "GET" => parse_key_only("CONFIG|GET", rest, |pattern| Command::ConfigGet { pattern }),
        "SET" => {
            let [param_frame, value_frame] = rest else {
                return Err(wrong_arity("CONFIG|SET"));
            };
            Ok(Command::ConfigSet {
                param: extract_string(param_frame)?,
                value: extract_string(value_frame)?,
            })
        }
        "REWRITE" => parse_no_args("CONFIG|REWRITE", rest, Command::ConfigRewrite),
        other => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown CONFIG subcommand '{other}'"
        ))),
    }
}

pub(super) fn parse_slowlog(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("SLOWLOG"));
    };

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let subcmd = uppercase_arg(subcmd_frame, &mut kw)?;
    match subcmd {
        "GET" => {
            let count = rest
                .first()
                .map(|f| parse_usize(f, "SLOWLOG"))
                .transpose()?;
            Ok(Command::SlowLogGet { count })
        }
        "LEN" => Ok(Command::SlowLogLen),
        "RESET" => Ok(Command::SlowLogReset),
        other => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown SLOWLOG subcommand '{other}'"
        ))),
    }
}

pub(super) fn parse_client(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((subcmd_frame, rest)) = args.split_first() else {
        return Err(wrong_arity("CLIENT"));
    };

    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let subcmd = uppercase_arg(subcmd_frame, &mut kw)?;
    match subcmd {
        "ID" => Ok(Command::ClientId),
        "GETNAME" => Ok(Command::ClientGetName),
        "LIST" => Ok(Command::ClientList),
        "KILL" => parse_client_kill(rest),
        "SETNAME" => {
            let Some(name_frame) = rest.first() else {
                return Err(wrong_arity("CLIENT SETNAME"));
            };
            let name = extract_string(name_frame)?;
            // CLIENT LIST prints the name inside a space-separated line, so
            // a space or newline in it would add fields or lines. Refuse
            // them as Redis does, and cap the length.
            if name.len() > MAX_CLIENT_NAME_LEN || name.bytes().any(|b| !(b'!'..=b'~').contains(&b))
            {
                return Err(ProtocolError::InvalidCommandFrame(
                    "Client names cannot contain spaces, newlines or special characters, \
                     and are at most 1024 bytes"
                        .into(),
                ));
            }
            Ok(Command::ClientSetName { name })
        }
        other => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown CLIENT subcommand '{other}'"
        ))),
    }
}

fn parse_client_kill(args: &[Frame]) -> Result<Command, ProtocolError> {
    if args.is_empty() {
        return Err(wrong_arity("CLIENT KILL"));
    }

    if args.len() == 1 {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        if let Some(word) = super::try_uppercase_arg(&args[0], &mut kw)? {
            if matches!(word, "ID" | "ADDR" | "TYPE" | "SKIPME") {
                return Err(ProtocolError::InvalidCommandFrame("syntax error".into()));
            }
        }
        return Ok(Command::ClientKill {
            target: ClientKillTarget::Addr(extract_string(&args[0])?),
        });
    }

    if !args.len().is_multiple_of(2) {
        return Err(ProtocolError::InvalidCommandFrame("syntax error".into()));
    }

    let mut id = None;
    let mut addr = None;
    let mut client_type = None;
    let mut skip_me = true;

    for [key_frame, val_frame] in args.as_chunks::<2>().0 {
        let mut kw = [0u8; MAX_KEYWORD_LEN];
        let filter = uppercase_arg(key_frame, &mut kw)?;
        match filter {
            "ID" => {
                id = Some(parse_u64(val_frame, "CLIENT KILL")?);
            }
            "ADDR" => {
                addr = Some(extract_string(val_frame)?);
            }
            "TYPE" => {
                let mut tkw = [0u8; MAX_KEYWORD_LEN];
                let ty_upper = super::try_uppercase_arg(val_frame, &mut tkw)?;
                client_type = Some(match ty_upper {
                    Some("NORMAL") => ClientType::Normal,
                    Some("PUBSUB") => ClientType::PubSub,
                    Some("MASTER") => ClientType::Master,
                    Some("REPLICA" | "SLAVE") => ClientType::Replica,
                    _ => {
                        let raw = extract_string(val_frame)?;
                        return Err(ProtocolError::InvalidCommandFrame(format!(
                            "Unknown client type '{raw}'"
                        )));
                    }
                });
            }
            "SKIPME" => {
                let raw = extract_raw_bytes(val_frame)?;
                if raw.eq_ignore_ascii_case(b"YES") {
                    skip_me = true;
                } else if raw.eq_ignore_ascii_case(b"NO") {
                    skip_me = false;
                } else {
                    return Err(ProtocolError::InvalidCommandFrame("syntax error".into()));
                }
            }
            _ => {
                return Err(ProtocolError::InvalidCommandFrame("syntax error".into()));
            }
        }
    }

    Ok(Command::ClientKill {
        target: ClientKillTarget::Filter {
            id,
            addr,
            client_type,
            skip_me,
        },
    })
}

pub(super) fn parse_auth(args: &[Frame]) -> Result<Command, ProtocolError> {
    match args {
        [pw] => Ok(Command::Auth {
            username: None,
            password: extract_string(pw)?,
        }),
        [user, pw] => Ok(Command::Auth {
            username: Some(extract_string(user)?),
            password: extract_string(pw)?,
        }),
        _ => Err(wrong_arity("AUTH")),
    }
}

pub(super) fn parse_wait(args: &[Frame]) -> Result<Command, ProtocolError> {
    let [replicas_frame, timeout_frame] = args else {
        return Err(wrong_arity("WAIT"));
    };
    let numreplicas = parse_u64(replicas_frame, "WAIT")?;
    let timeout_ms = parse_u64(timeout_frame, "WAIT")?;
    Ok(Command::Wait {
        numreplicas,
        timeout_ms,
    })
}

pub(super) fn parse_command_cmd(args: &[Frame]) -> Result<Command, ProtocolError> {
    let Some((sub_frame, rest)) = args.split_first() else {
        return Ok(Command::Command {
            subcommand: None,
            args: vec![],
        });
    };
    let mut kw = [0u8; MAX_KEYWORD_LEN];
    let sub = uppercase_arg(sub_frame, &mut kw)?;
    match sub {
        "COUNT" | "GETKEYS" | "LIST" => Ok(Command::Command {
            subcommand: Some(sub.to_owned()),
            args: vec![],
        }),
        "INFO" | "DOCS" => {
            let names = rest
                .iter()
                .map(|f| {
                    let mut s = extract_string(f)?;
                    s.make_ascii_uppercase();
                    Ok(s)
                })
                .collect::<Result<Vec<_>, ProtocolError>>()?;
            Ok(Command::Command {
                subcommand: Some(sub.to_owned()),
                args: names,
            })
        }
        _ => Err(ProtocolError::InvalidCommandFrame(format!(
            "unknown COMMAND subcommand: {sub}"
        ))),
    }
}
