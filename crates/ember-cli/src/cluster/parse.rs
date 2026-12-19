//! Parsing and formatting helpers for cluster responses and node metadata.

use ember_client::ClientError;
use ember_protocol::Frame;

use super::SLOT_COUNT;

/// Parsed node entry from `CLUSTER NODES` output.
#[derive(Clone, Debug)]
pub(super) struct NodeInfo {
    pub(super) id: String,
    pub(super) addr: String,
    pub(super) is_primary: bool,
    pub(super) is_fail: bool,
    pub(super) is_pfail: bool,
    pub(super) is_handshake: bool,
    pub(super) slots: Vec<u16>,
}

impl NodeInfo {
    /// Returns `true` if the node is a healthy primary (not in `fail`,
    /// `fail?`/`pfail`, or `handshake` state).
    pub fn is_healthy_primary(&self) -> bool {
        self.is_primary && !self.is_fail && !self.is_pfail && !self.is_handshake
    }
}

/// Parses `CLUSTER NODES` output into structured [`NodeInfo`] records.
pub(super) fn parse_nodes_output(output: &str) -> Vec<NodeInfo> {
    let mut nodes = Vec::new();

    for line in output.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 8 {
            continue;
        }

        let id = parts[0].to_string();
        // Address format: `host:port@gossip_port` or `host:port`.
        let addr = parts[1].split('@').next().unwrap_or(parts[1]).to_string();
        let flags = parts[2];

        let is_primary = flags.split(',').any(|f| f == "master");
        let is_fail = flags.split(',').any(|f| f == "fail");
        let is_pfail = flags.split(',').any(|f| f == "fail?" || f == "pfail");
        let is_handshake = flags.split(',').any(|f| f == "handshake");

        let mut slots = Vec::new();
        for slot_spec in &parts[8..] {
            // Skip migration markers such as `[5461-<-node_id]` or `[5461->-node_id]`.
            if slot_spec.starts_with('[') {
                continue;
            }
            if let Some((start_s, end_s)) = slot_spec.split_once('-') {
                if let (Ok(start), Ok(end)) = (start_s.parse::<u16>(), end_s.parse::<u16>()) {
                    if start <= end {
                        let clamped_end = end.min(SLOT_COUNT - 1);
                        slots.extend(start..=clamped_end);
                    }
                }
            } else if let Ok(s) = slot_spec.parse::<u16>() {
                if s < SLOT_COUNT {
                    slots.push(s);
                }
            }
        }

        nodes.push(NodeInfo {
            id,
            addr,
            is_primary,
            is_fail,
            is_pfail,
            is_handshake,
            slots,
        });
    }

    nodes
}

/// Finds the node whose ID matches `id` exactly or uniquely by prefix.
///
/// An ambiguous prefix returns an error so a short ID can never silently
/// select the wrong node.
pub(super) fn find_node<'a>(nodes: &'a [NodeInfo], id: &str) -> Result<&'a NodeInfo, String> {
    if let Some(node) = nodes.iter().find(|n| n.id == id) {
        return Ok(node);
    }
    let mut matches = nodes.iter().filter(|n| n.id.starts_with(id));
    match (matches.next(), matches.next()) {
        (Some(node), None) => Ok(node),
        (None, _) => Err(format!("'{id}' not found in cluster")),
        (Some(_), Some(_)) => Err(format!(
            "'{id}' matches more than one node; give more of the id"
        )),
    }
}

/// Parses a `host:port` (or bracketed IPv6 `[host]:port`) address without
/// allocating. Rejects empty hosts and invalid ports.
pub(super) fn parse_host_port(addr: &str) -> Result<(&str, u16), String> {
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, port_str) = rest
            .split_once("]:")
            .ok_or_else(|| "expected [host]:port format".to_string())?;
        if host.is_empty() {
            return Err("host cannot be empty".to_string());
        }
        let port = port_str
            .parse::<u16>()
            .map_err(|_| format!("invalid port '{port_str}'"))?;
        return Ok((host, port));
    }

    let (host, port_str) = addr
        .rsplit_once(':')
        .ok_or_else(|| "expected host:port format".to_string())?;
    if host.is_empty() {
        return Err("host cannot be empty".to_string());
    }
    let port = port_str
        .parse::<u16>()
        .map_err(|_| format!("invalid port '{port_str}'"))?;
    Ok((host, port))
}

/// Parses a `field:value` entry from `CLUSTER INFO` output without allocating.
pub(super) fn parse_cluster_info_field<'a>(info: &'a str, field: &str) -> Option<&'a str> {
    info.lines().find_map(|line| {
        line.trim()
            .strip_prefix(field)?
            .strip_prefix(':')
            .map(str::trim)
    })
}

/// Extracts a list of strings from a `Frame::Array` reply.
///
/// Server error replies and non-array frames are returned as `Err` rather than
/// an empty list so callers never mistake an error for an empty slot.
pub(super) fn frame_to_string_list(frame: &Frame) -> Result<Vec<String>, String> {
    match frame {
        Frame::Array(items) => items
            .iter()
            .map(|f| match f {
                Frame::Bulk(b) => Ok(String::from_utf8_lossy(b).into_owned()),
                Frame::Simple(s) => Ok(s.clone()),
                other => Err(format!("unexpected element {other:?}")),
            })
            .collect(),
        Frame::Error(e) => Err(e.clone()),
        other => Err(format!("unexpected reply {other:?}")),
    }
}

/// Extracts the string content from a reply frame.
pub(super) fn frame_to_string(frame: &Frame) -> String {
    match frame {
        Frame::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
        Frame::Simple(s) => s.clone(),
        Frame::Error(e) => e.clone(),
        Frame::Integer(n) => n.to_string(),
        _ => String::new(),
    }
}

/// Returns `true` if the frame is a `Simple("OK")` response.
pub(super) fn is_ok(frame: &Frame) -> bool {
    matches!(frame, Frame::Simple(s) if s == "OK")
}

/// Extracts a human-readable message from a client command result.
pub(super) fn result_msg(r: &Result<Frame, ClientError>) -> String {
    match r {
        Ok(f) => frame_to_string(f),
        Err(e) => e.to_string(),
    }
}

/// Truncates `s` to at most `max_len` bytes on a UTF-8 char boundary.
pub(super) fn truncate_id(s: &str, max_len: usize) -> &str {
    &s[..s.floor_char_boundary(max_len)]
}

/// Finds contiguous ranges of uncovered slots for error reporting.
pub(super) fn find_uncovered_ranges(coverage: &[bool]) -> Vec<(u16, u16)> {
    let mut ranges = Vec::new();
    let mut start: Option<u16> = None;

    for (i, &covered) in coverage.iter().enumerate() {
        if !covered {
            start.get_or_insert(i as u16);
        } else if let Some(s) = start.take() {
            ranges.push((s, i as u16 - 1));
        }
    }
    if let Some(s) = start {
        ranges.push((s, coverage.len() as u16 - 1));
    }
    ranges
}

/// Formats slot ranges for display (e.g. `"0-5460, 10923-16383"`).
pub(super) fn format_slot_ranges(ranges: &[(u16, u16)]) -> String {
    ranges
        .iter()
        .map(|&(start, end)| {
            if start == end {
                start.to_string()
            } else {
                format!("{start}-{end}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ember_protocol::Frame;

    use super::{
        find_node, find_uncovered_ranges, format_slot_ranges, frame_to_string_list,
        parse_cluster_info_field, parse_host_port, parse_nodes_output, truncate_id,
    };
    use crate::cluster::SLOT_COUNT;

    #[test]
    fn parse_host_port_valid_and_ipv6() {
        assert_eq!(
            parse_host_port("127.0.0.1:7001").unwrap(),
            ("127.0.0.1", 7001)
        );
        assert_eq!(
            parse_host_port("node1.example.com:6379").unwrap(),
            ("node1.example.com", 6379)
        );
        assert_eq!(parse_host_port("[::1]:6379").unwrap(), ("::1", 6379));
    }

    #[test]
    fn parse_host_port_rejects_invalid_and_empty_host() {
        assert!(parse_host_port("no-port").is_err());
        assert!(parse_host_port("host:abc").is_err());
        assert!(parse_host_port(":6379").is_err());
        assert!(parse_host_port("[]:6379").is_err());
        assert!(parse_host_port("[::1]").is_err());
    }

    #[test]
    fn parse_cluster_info_field_zero_alloc() {
        let info = "cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_known_nodes:3\r\n";
        assert_eq!(parse_cluster_info_field(info, "cluster_state"), Some("ok"));
        assert_eq!(
            parse_cluster_info_field(info, "cluster_slots_assigned"),
            Some("16384")
        );
        assert_eq!(
            parse_cluster_info_field(info, "cluster_known_nodes"),
            Some("3")
        );
        assert_eq!(parse_cluster_info_field(info, "cluster"), None);
        assert_eq!(parse_cluster_info_field(info, "nonexistent"), None);
    }

    #[test]
    fn parse_nodes_output_flags_and_slots() {
        let output = "\
aaa111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-5460\n\
bbb222 127.0.0.1:7002@17002 master,nofailover - 0 0 2 connected 5461-10922\n\
ccc333 127.0.0.1:7003@17003 slave bbb222 0 0 2 connected\n\
ddd444 127.0.0.1:7004@17004 master,fail? - 0 0 3 disconnected\n\
eee555 127.0.0.1:7005@17005 master,fail - 0 0 4 disconnected\n\
fff666 127.0.0.1:7006@17006 handshake - 0 0 0 disconnected\n\
ggg777 :0@0 noaddr - 0 0 0 disconnected\n\
hhh888 127.0.0.1:7008@17008 master,handshake - 0 0 5 disconnected\n";

        let nodes = parse_nodes_output(output);
        assert_eq!(nodes.len(), 8);

        // myself,master
        assert!(
            nodes[0].is_primary
                && !nodes[0].is_fail
                && !nodes[0].is_pfail
                && !nodes[0].is_handshake
        );
        assert!(nodes[0].is_healthy_primary());
        assert_eq!(nodes[0].addr, "127.0.0.1:7001");
        assert_eq!(nodes[0].slots.len(), 5461);

        // master,nofailover must NOT match fail
        assert!(
            nodes[1].is_primary
                && !nodes[1].is_fail
                && !nodes[1].is_pfail
                && !nodes[1].is_handshake
        );
        assert!(nodes[1].is_healthy_primary());
        assert_eq!(nodes[1].slots.len(), 5462);

        // slave
        assert!(!nodes[2].is_primary && !nodes[2].is_fail && !nodes[2].is_pfail);
        assert!(!nodes[2].is_healthy_primary());
        assert!(nodes[2].slots.is_empty());

        // master,fail? -> pfail, NOT fail, NOT healthy primary
        assert!(nodes[3].is_primary && !nodes[3].is_fail && nodes[3].is_pfail);
        assert!(!nodes[3].is_healthy_primary());

        // master,fail -> fail, NOT pfail, NOT healthy primary
        assert!(nodes[4].is_primary && nodes[4].is_fail && !nodes[4].is_pfail);
        assert!(!nodes[4].is_healthy_primary());

        // handshake and noaddr must NOT be classified as primaries
        assert!(!nodes[5].is_primary && !nodes[5].is_fail && nodes[5].is_handshake);
        assert!(!nodes[5].is_healthy_primary());
        assert!(!nodes[6].is_primary && !nodes[6].is_fail && !nodes[6].is_handshake);
        assert!(!nodes[6].is_healthy_primary());

        // master,handshake -> handshake, NOT healthy primary
        assert!(nodes[7].is_primary && nodes[7].is_handshake);
        assert!(!nodes[7].is_healthy_primary());
    }

    #[test]
    fn parse_nodes_output_empty() {
        assert!(parse_nodes_output("").is_empty());
        assert!(parse_nodes_output("  \n  \n").is_empty());
    }

    #[test]
    fn find_node_exact_prefix_and_ambiguous() {
        let output = "\
abc111 127.0.0.1:7001@17001 master - 0 0 1 connected 0-10\n\
abc222 127.0.0.1:7002@17002 master - 0 0 2 connected 11-20\n";
        let nodes = parse_nodes_output(output);

        assert_eq!(find_node(&nodes, "abc111").unwrap().id, "abc111");
        assert_eq!(find_node(&nodes, "abc1").unwrap().id, "abc111");
        assert!(find_node(&nodes, "abc").is_err());
        assert!(find_node(&nodes, "zzz").is_err());
    }

    #[test]
    fn find_uncovered_ranges_and_format() {
        assert!(find_uncovered_ranges(&vec![true; SLOT_COUNT as usize]).is_empty());
        assert_eq!(find_uncovered_ranges(&[false; 10]), vec![(0, 9)]);

        let mut coverage = vec![true; 10];
        coverage[3] = false;
        coverage[4] = false;
        assert_eq!(find_uncovered_ranges(&coverage), vec![(3, 4)]);

        assert_eq!(format_slot_ranges(&[(0, 5460)]), "0-5460");
        assert_eq!(
            format_slot_ranges(&[(0, 5460), (10923, 16383)]),
            "0-5460, 10923-16383"
        );
        assert_eq!(format_slot_ranges(&[(42, 42)]), "42");
    }

    #[test]
    fn frame_to_string_list_variants() {
        let frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"key1")),
            Frame::Bulk(Bytes::from_static(b"key2")),
        ]);
        assert_eq!(frame_to_string_list(&frame).unwrap(), vec!["key1", "key2"]);
        assert!(frame_to_string_list(&Frame::Array(vec![]))
            .unwrap()
            .is_empty());
        assert!(frame_to_string_list(&Frame::Simple("OK".into())).is_err());
        assert!(frame_to_string_list(&Frame::Error("ERR slot".into())).is_err());
    }

    #[test]
    fn truncate_id_boundaries() {
        assert_eq!(truncate_id("abc", 8), "abc");
        assert_eq!(truncate_id("abcdefgh", 8), "abcdefgh");
        assert_eq!(truncate_id("abcdefghijklmnop", 8), "abcdefgh");
        // 2-byte char 'é' occupies bytes 6..8 — truncating at 7 stops at 6.
        assert_eq!(truncate_id("abcdefé", 7), "abcdef");
    }
}
