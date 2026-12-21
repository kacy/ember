#![no_main]

use ember_cluster::{ClusterSecret, ClusterState, GossipMessage};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let secret = ClusterSecret::from_password("ember-fuzz-cluster-secret");

    // 1. Unauthenticated gossip wire codec + authenticated round-trip.
    if let Ok(msg) = GossipMessage::decode(data) {
        let wire = msg.encode();
        let reparsed = GossipMessage::decode(&wire).expect("encoded gossip message must decode");
        assert_eq!(reparsed, msg);

        let signed = msg.encode_authenticated(&secret);
        let verified = GossipMessage::decode_authenticated(&signed, &secret)
            .expect("freshly signed gossip message must verify");
        assert_eq!(verified, msg);
    }

    // 2. Authenticated gossip envelope decoder (timestamp + HMAC-SHA256 verification).
    let _ = GossipMessage::decode_authenticated(data, &secret);

    // 3. Persisted `nodes.conf` parser on valid UTF-8 inputs.
    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok((state, incarnation)) = ClusterState::from_nodes_conf(text) {
            let rendered = state.to_nodes_conf(incarnation);
            let _ = ClusterState::from_nodes_conf(&rendered)
                .expect("rendered nodes.conf must re-parse cleanly");
        }
    }
});
