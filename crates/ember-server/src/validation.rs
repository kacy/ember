//! Command size and payload limit validation.

use ember_protocol::types::Frame;
use ember_protocol::Command;

use crate::config::ConnectionLimits;

/// Maximum byte length allowed for a pub/sub channel name.
pub(crate) const MAX_CHANNEL_LEN: usize = 4096;

/// Validates key, pattern, channel, and value sizes for a parsed command.
///
/// Returns an error frame if any key exceeds `limits.max_key_len`, any glob
/// pattern exceeds `limits.max_pattern_len`, any pub/sub channel exceeds the
/// channel limit, any value or computed target size exceeds
/// `limits.max_value_len`, or the combined payload of a bulk command exceeds
/// `limits.max_command_memory`. Returns `None` when the command passes.
pub(crate) fn validate_command_sizes(cmd: &Command, limits: &ConnectionLimits) -> Option<Frame> {
    let max_key_len = limits.max_key_len;
    let max_value_len = limits.max_value_len;
    let max_command_memory = limits.max_command_memory;
    let max_pattern_len = limits.max_pattern_len;
    let max_channel_len = max_key_len.min(MAX_CHANNEL_LEN);

    for key in cmd.keys().iter() {
        if key.len() > max_key_len {
            return Some(Frame::Error(format!(
                "ERR key length {} exceeds limit of {max_key_len} bytes",
                key.len()
            )));
        }
    }

    let check_val = |len: usize| {
        (len > max_value_len).then(|| {
            Frame::Error(format!(
                "ERR value length {len} exceeds limit of {max_value_len} bytes"
            ))
        })
    };
    let check_total = |total: usize| {
        (total > max_command_memory).then(|| {
            Frame::Error(format!(
                "ERR command payload {total} bytes exceeds limit of {max_command_memory} bytes"
            ))
        })
    };
    let check_pattern = |pat: &str| {
        (pat.len() > max_pattern_len).then(|| {
            Frame::Error(format!(
                "ERR pattern length {} exceeds limit of {max_pattern_len} bytes",
                pat.len()
            ))
        })
    };
    let check_channel = |ch: &str| {
        (ch.len() > max_channel_len).then(|| {
            Frame::Error(format!(
                "ERR channel length {} exceeds limit of {max_channel_len} bytes",
                ch.len()
            ))
        })
    };

    // check glob patterns, channels, offsets, and payload sizes
    match cmd {
        Command::Keys { pattern } | Command::ConfigGet { pattern } => {
            if let Some(err) = check_pattern(pattern) {
                return Some(err);
            }
        }
        Command::Scan {
            pattern: Some(pat), ..
        }
        | Command::HScan {
            pattern: Some(pat), ..
        }
        | Command::SScan {
            pattern: Some(pat), ..
        }
        | Command::ZScan {
            pattern: Some(pat), ..
        }
        | Command::PubSubChannels { pattern: Some(pat) }
        | Command::ProtoScan {
            pattern: Some(pat), ..
        }
        | Command::ProtoFind {
            pattern: Some(pat), ..
        } => {
            if let Some(err) = check_pattern(pat) {
                return Some(err);
            }
        }
        Command::Publish { channel, message } => {
            if let Some(err) = check_channel(channel).or_else(|| check_val(message.len())) {
                return Some(err);
            }
        }
        Command::Subscribe { channels }
        | Command::Unsubscribe { channels }
        | Command::PubSubNumSub { channels } => {
            for ch in channels {
                if let Some(err) = check_channel(ch) {
                    return Some(err);
                }
            }
        }
        Command::PSubscribe { patterns } => {
            for pat in patterns {
                if let Some(err) = check_pattern(pat) {
                    return Some(err);
                }
            }
        }
        Command::PUnsubscribe { patterns } => {
            for pat in patterns {
                if let Some(err) = check_channel(pat) {
                    return Some(err);
                }
            }
        }
        Command::Set { value, .. }
        | Command::Append { value, .. }
        | Command::GetSet { value, .. }
        | Command::LSet { value, .. }
        | Command::Restore { data: value, .. }
        | Command::ProtoSet { data: value, .. } => {
            if let Some(err) = check_val(value.len()) {
                return Some(err);
            }
        }
        Command::SetRange { offset, value, .. } => {
            if let Some(err) = check_val(offset.saturating_add(value.len())) {
                return Some(err);
            }
        }
        Command::SetBit { offset, .. } => {
            if (*offset / 8) >= max_value_len as u64 {
                return Some(Frame::Error(format!(
                    "ERR bit offset {offset} exceeds value length limit of {max_value_len} bytes"
                )));
            }
        }
        Command::LInsert { pivot, value, .. } => {
            if let Some(err) = check_val(pivot.len()).or_else(|| check_val(value.len())) {
                return Some(err);
            }
        }
        Command::MSet { pairs } | Command::MSetNx { pairs } => {
            let mut total = 0usize;
            for (k, v) in pairs {
                if let Some(err) = check_val(v.len()) {
                    return Some(err);
                }
                total = total.saturating_add(k.len()).saturating_add(v.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::LPush { values, .. }
        | Command::LPushX { values, .. }
        | Command::RPush { values, .. }
        | Command::RPushX { values, .. } => {
            let mut total = 0usize;
            for v in values {
                if let Some(err) = check_val(v.len()) {
                    return Some(err);
                }
                total = total.saturating_add(v.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::HSet { fields, .. } | Command::HMSet { fields, .. } => {
            let mut total = 0usize;
            for (f, v) in fields {
                if let Some(err) = check_val(v.len()) {
                    return Some(err);
                }
                total = total.saturating_add(f.len()).saturating_add(v.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::SAdd { members, .. } => {
            let mut total = 0usize;
            for m in members {
                if let Some(err) = check_val(m.len()) {
                    return Some(err);
                }
                total = total.saturating_add(m.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::PfAdd { elements, .. } => {
            let mut total = 0usize;
            for elem in elements {
                if let Some(err) = check_val(elem.len()) {
                    return Some(err);
                }
                total = total.saturating_add(elem.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::ZAdd { members, .. } => {
            let mut total = 0usize;
            for (_, m) in members {
                if let Some(err) = check_val(m.len()) {
                    return Some(err);
                }
                total = total.saturating_add(m.len());
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::VAdd {
            element, vector, ..
        } => {
            let vec_bytes = vector.len().saturating_mul(std::mem::size_of::<f32>());
            if let Some(err) = check_val(element.len())
                .or_else(|| check_val(vec_bytes))
                .or_else(|| check_total(element.len().saturating_add(vec_bytes)))
            {
                return Some(err);
            }
        }
        Command::VAddBatch { entries, .. } => {
            let mut total = 0usize;
            for (element, vector) in entries {
                let vec_bytes = vector.len().saturating_mul(std::mem::size_of::<f32>());
                if let Some(err) = check_val(element.len()).or_else(|| check_val(vec_bytes)) {
                    return Some(err);
                }
                total = total
                    .saturating_add(element.len())
                    .saturating_add(vec_bytes);
            }
            if let Some(err) = check_total(total) {
                return Some(err);
            }
        }
        Command::ProtoSetField {
            field_path, value, ..
        } => {
            if let Some(err) = check_val(field_path.len()).or_else(|| check_val(value.len())) {
                return Some(err);
            }
        }
        Command::ProtoRegister { name, descriptor } => {
            if name.len() > max_key_len {
                return Some(Frame::Error(format!(
                    "ERR key length {} exceeds limit of {max_key_len} bytes",
                    name.len()
                )));
            }
            if let Some(err) = check_val(descriptor.len()) {
                return Some(err);
            }
        }
        _ => {}
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    const DEFAULT_MAX_KEY_LEN: usize = 512 * 1024;
    const DEFAULT_MAX_VALUE_LEN: usize = 512 * 1024 * 1024;
    const DEFAULT_MAX_COMMAND_MEMORY: usize = 128 * 1024 * 1024;

    fn test_limits(
        max_key_len: usize,
        max_value_len: usize,
        max_command_memory: usize,
    ) -> ConnectionLimits {
        let mut limits = crate::config::EmberConfig::default()
            .connection_limits()
            .unwrap();
        limits.max_key_len = max_key_len;
        limits.max_value_len = max_value_len;
        limits.max_command_memory = max_command_memory;
        limits
    }

    fn default_limits() -> ConnectionLimits {
        test_limits(
            DEFAULT_MAX_KEY_LEN,
            DEFAULT_MAX_VALUE_LEN,
            DEFAULT_MAX_COMMAND_MEMORY,
        )
    }

    #[test]
    fn normal_set_passes_validation() {
        let cmd = Command::Set {
            key: "foo".into(),
            value: Bytes::from_static(b"bar"),
            expire: None,
            nx: false,
            xx: false,
        };
        assert!(validate_command_sizes(&cmd, &default_limits()).is_none());
    }

    #[test]
    fn oversized_key_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmd = Command::Get { key: big_key };
        let err = validate_command_sizes(&cmd, &default_limits()).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("key length")));
    }

    #[test]
    fn key_at_limit_passes() {
        let key = "k".repeat(DEFAULT_MAX_KEY_LEN);
        let cmd = Command::Get { key };
        assert!(validate_command_sizes(&cmd, &default_limits()).is_none());
    }

    #[test]
    fn oversized_value_in_set_rejected() {
        let max_val = 16;
        let big_val = Bytes::from(vec![0u8; max_val + 1]);
        let cmd = Command::Set {
            key: "k".into(),
            value: big_val,
            expire: None,
            nx: false,
            xx: false,
        };
        let limits = test_limits(DEFAULT_MAX_KEY_LEN, max_val, 1024);
        let err = validate_command_sizes(&cmd, &limits).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("value length")));
    }

    #[test]
    fn oversized_key_in_mset_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmd = Command::MSet {
            pairs: vec![(big_key, Bytes::from_static(b"v"))],
        };
        let err = validate_command_sizes(&cmd, &default_limits()).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("key length")));
    }

    #[test]
    fn oversized_value_in_lpush_rejected() {
        let max_val = 16;
        let big_val = Bytes::from(vec![0u8; max_val + 1]);
        let cmd = Command::LPush {
            key: "mylist".into(),
            values: vec![Bytes::from_static(b"ok"), big_val],
        };
        let limits = test_limits(DEFAULT_MAX_KEY_LEN, max_val, 1024);
        let err = validate_command_sizes(&cmd, &limits).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("value length")));
    }

    #[test]
    fn oversized_value_in_write_commands_rejected() {
        let max_val = 16;
        let big = Bytes::from(vec![b'a'; max_val + 1]);
        let big_str = "a".repeat(max_val + 1);
        let cmds = [
            Command::GetSet {
                key: "k".into(),
                value: big.clone(),
            },
            Command::SetRange {
                key: "k".into(),
                offset: 0,
                value: big.clone(),
            },
            Command::SetRange {
                key: "k".into(),
                offset: max_val,
                value: Bytes::from_static(b"x"),
            },
            Command::SetBit {
                key: "k".into(),
                offset: (max_val as u64) * 8,
                value: 1,
            },
            Command::Append {
                key: "k".into(),
                value: big.clone(),
            },
            Command::LSet {
                key: "k".into(),
                index: 0,
                value: big.clone(),
            },
            Command::LPushX {
                key: "k".into(),
                values: vec![big.clone()],
            },
            Command::RPushX {
                key: "k".into(),
                values: vec![big.clone()],
            },
            Command::HMSet {
                key: "k".into(),
                fields: vec![("f".into(), big.clone())],
            },
            Command::LInsert {
                key: "k".into(),
                before: true,
                pivot: Bytes::from_static(b"p"),
                value: big.clone(),
            },
            Command::SAdd {
                key: "k".into(),
                members: vec![big_str.clone()],
            },
            Command::PfAdd {
                key: "k".into(),
                elements: vec![big.clone()],
            },
            Command::ZAdd {
                key: "k".into(),
                flags: Default::default(),
                members: vec![(1.0, big_str.clone())],
            },
            Command::VAdd {
                key: "k".into(),
                element: "e".into(),
                vector: vec![0.0; 5], // 20 bytes > 16
                metric: 0,
                quantization: 0,
                connectivity: 16,
                expansion_add: 64,
            },
            Command::VAddBatch {
                key: "k".into(),
                entries: vec![("e".into(), vec![0.0; 5])],
                dim: 5,
                metric: 0,
                quantization: 0,
                connectivity: 16,
                expansion_add: 64,
            },
            Command::ProtoSetField {
                key: "k".into(),
                field_path: "f".into(),
                value: big_str,
            },
            Command::ProtoRegister {
                name: "s".into(),
                descriptor: big.clone(),
            },
            Command::ProtoSet {
                key: "k".into(),
                type_name: "T".into(),
                data: big,
                expire: None,
                nx: false,
                xx: false,
            },
        ];
        let limits = test_limits(64, max_val, 1024);
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("value length")),
                "{}: {err:?}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn oversized_glob_patterns_rejected() {
        let limits = default_limits();
        let long_pat = "*".repeat(limits.max_pattern_len + 1);
        let cmds = [
            Command::Keys {
                pattern: long_pat.clone(),
            },
            Command::ConfigGet {
                pattern: long_pat.clone(),
            },
            Command::Scan {
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::HScan {
                key: "h".into(),
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::SScan {
                key: "s".into(),
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::ZScan {
                key: "z".into(),
                cursor: 0,
                pattern: Some(long_pat.clone()),
                count: None,
            },
            Command::PubSubChannels {
                pattern: Some(long_pat.clone()),
            },
            Command::PSubscribe {
                patterns: vec![long_pat],
            },
        ];
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("pattern length")),
                "{}: {err:?}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn oversized_pubsub_channels_rejected() {
        let limits = default_limits();
        let long_ch = "c".repeat(MAX_CHANNEL_LEN + 1);
        let cmds = [
            Command::Subscribe {
                channels: vec![long_ch.clone()],
            },
            Command::Unsubscribe {
                channels: vec![long_ch.clone()],
            },
            Command::PUnsubscribe {
                patterns: vec![long_ch.clone()],
            },
            Command::Publish {
                channel: long_ch,
                message: Bytes::from_static(b"hi"),
            },
        ];
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("channel length")),
                "{}: {err:?}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn oversized_key_in_del_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmd = Command::Del {
            keys: vec!["ok".into(), big_key],
        };
        let err = validate_command_sizes(&cmd, &default_limits()).unwrap();
        assert!(matches!(err, Frame::Error(ref msg) if msg.contains("key length")));
    }

    #[test]
    fn oversized_key_in_any_position_rejected() {
        let big_key = "x".repeat(DEFAULT_MAX_KEY_LEN + 1);
        let cmds = [
            Command::SUnionStore {
                dest: "d".into(),
                keys: vec!["a".into(), big_key.clone()],
            },
            Command::MSetNx {
                pairs: vec![("a".into(), Bytes::new()), (big_key.clone(), Bytes::new())],
            },
            Command::Rename {
                key: "a".into(),
                newkey: big_key,
            },
        ];
        let limits = default_limits();
        for cmd in &cmds {
            let err = validate_command_sizes(cmd, &limits);
            assert!(
                matches!(err, Some(Frame::Error(ref msg)) if msg.contains("key length")),
                "{}",
                cmd.command_name()
            );
        }
    }

    #[test]
    fn commands_without_keys_pass() {
        let limits = default_limits();
        assert!(validate_command_sizes(&Command::Ping(None), &limits).is_none());
        assert!(validate_command_sizes(&Command::DbSize, &limits).is_none());
    }
}
