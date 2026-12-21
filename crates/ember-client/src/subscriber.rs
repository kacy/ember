//! Pub/sub subscriber mode.
//!
//! When a connection issues [`Client::subscribe`] or [`Client::psubscribe`] it
//! enters pub/sub mode: the server will push [`Message`] frames whenever a
//! matching publish event occurs. Normal request-response commands cannot be
//! issued on the same connection while it is in sub mode.
//!
//! Call [`Subscriber::into_client`] when done to unsubscribe from all active
//! channels and patterns and reclaim the underlying [`Client`].

use std::collections::{HashSet, VecDeque};

use bytes::Bytes;
use ember_protocol::types::Frame;

use crate::connection::{Client, ClientError};
use crate::decode::bulk_bytes;
use crate::frame_builder;

/// Maximum number of pub/sub messages buffered while waiting for subscribe or
/// unsubscribe confirmations. Caps memory usage if a busy channel floods the
/// connection before confirmations arrive.
const MAX_PENDING_MESSAGES: usize = 4096;

/// A message pushed by the server to a subscribed connection.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Message {
    /// The channel the message was published to.
    pub channel: Bytes,
    /// The message payload.
    pub data: Bytes,
    /// Set only for pattern-matched messages (`PSUBSCRIBE`). Contains the
    /// pattern that matched the channel.
    pub pattern: Option<Bytes>,
}

/// A connection locked into pub/sub mode.
///
/// Obtained by calling [`Client::subscribe`] or [`Client::psubscribe`].
/// The underlying transport is consumed; create a separate [`Client`]
/// for regular commands while this subscriber is active, or call
/// [`into_client`](Self::into_client) to leave subscriber mode cleanly.
///
/// # Example
///
/// ```no_run
/// use ember_client::Client;
///
/// #[tokio::main]
/// async fn main() -> Result<(), ember_client::ClientError> {
///     let mut publisher = Client::connect("127.0.0.1", 6379).await?;
///     let subscriber_conn = Client::connect("127.0.0.1", 6379).await?;
///
///     let mut sub = subscriber_conn.subscribe(&["news"]).await?;
///
///     publisher.publish("news", "breaking: hello world").await?;
///
///     let msg = sub.recv().await?;
///     println!("got: {:?}", msg.data);
///
///     let mut client = sub.into_client().await?;
///     client.ping().await?;
///     Ok(())
/// }
/// ```
#[derive(Debug)]
pub struct Subscriber {
    inner: Client,
    /// Messages that arrived while waiting for a confirmation, returned by
    /// [`recv`](Self::recv) before reading further from the socket.
    pending: VecDeque<Message>,
    subs: SubscriptionState,
}

impl Subscriber {
    pub(crate) fn new(inner: Client) -> Self {
        Self {
            inner,
            pending: VecDeque::new(),
            subs: SubscriptionState::default(),
        }
    }

    /// Returns the total number of active channel and pattern subscriptions
    /// last reported by the server.
    pub fn subscription_count(&self) -> usize {
        self.subs.remaining
    }

    /// Whether an earlier failure or cancelled operation left the underlying
    /// connection unusable.
    pub fn is_broken(&self) -> bool {
        self.inner.is_broken()
    }

    /// Blocks until the next message arrives on any subscribed channel or
    /// pattern.
    ///
    /// Subscription confirmation frames are processed silently; only actual
    /// message frames are returned.
    pub async fn recv(&mut self) -> Result<Message, ClientError> {
        if self.inner.is_broken() {
            return Err(ClientError::Disconnected);
        }
        if let Some(msg) = self.pending.pop_front() {
            return Ok(msg);
        }
        let mut tx = self.inner.begin_exchange()?;
        loop {
            match parse_push(tx.read_message().await?)? {
                Push::Message(msg) => {
                    tx.commit();
                    return Ok(msg);
                }
                Push::Confirmation { kind, name, count } => {
                    self.subs.apply(kind, name, count);
                }
            }
        }
    }

    /// Subscribes to additional channels without leaving subscriber mode.
    pub async fn subscribe(&mut self, channels: &[&str]) -> Result<(), ClientError> {
        if channels.is_empty() {
            return Ok(());
        }
        self.send_and_confirm(b"SUBSCRIBE", channels, channels.len())
            .await
    }

    /// Subscribes to additional glob patterns without leaving subscriber mode.
    pub async fn psubscribe(&mut self, patterns: &[&str]) -> Result<(), ClientError> {
        if patterns.is_empty() {
            return Ok(());
        }
        self.send_and_confirm(b"PSUBSCRIBE", patterns, patterns.len())
            .await
    }

    /// Unsubscribes from the given channels, or from every subscribed channel
    /// when `channels` is empty.
    ///
    /// Does not touch pattern subscriptions. Call [`into_client`](Self::into_client)
    /// when you want to unsubscribe from everything and reclaim the [`Client`].
    pub async fn unsubscribe(&mut self, channels: &[&str]) -> Result<(), ClientError> {
        // Without names the server confirms each subscribed channel, or sends
        // one confirmation with an empty name when none are subscribed.
        let expected = if channels.is_empty() {
            self.subs.channels.len().max(1)
        } else {
            channels.len()
        };
        self.send_and_confirm(b"UNSUBSCRIBE", channels, expected)
            .await
    }

    /// Unsubscribes from the given glob patterns, or from every subscribed
    /// pattern when `patterns` is empty.
    ///
    /// Does not touch exact channel subscriptions.
    pub async fn punsubscribe(&mut self, patterns: &[&str]) -> Result<(), ClientError> {
        let expected = if patterns.is_empty() {
            self.subs.patterns.len().max(1)
        } else {
            patterns.len()
        };
        self.send_and_confirm(b"PUNSUBSCRIBE", patterns, expected)
            .await
    }

    /// Unsubscribes from all remaining channels and patterns, then returns the
    /// underlying [`Client`] ready for normal request-response commands.
    pub async fn into_client(mut self) -> Result<Client, ClientError> {
        if self.inner.is_broken() {
            return Err(ClientError::Disconnected);
        }
        if !self.subs.channels.is_empty() {
            self.unsubscribe(&[]).await?;
        }
        if !self.subs.patterns.is_empty() {
            self.punsubscribe(&[]).await?;
        }
        Ok(self.inner)
    }

    /// Sends `command` with `names` and reads replies until `expected`
    /// confirmations have arrived. Messages that arrive in between are kept
    /// for [`recv`](Self::recv), so none is lost or taken for a confirmation.
    ///
    /// Holds the connection poisoned across the entire write + confirmation
    /// loop: cancellation, timeouts, protocol/server errors (including partial
    /// multi-channel errors), or overflowing `pending` all leave the underlying
    /// connection marked broken to prevent stream desync.
    async fn send_and_confirm(
        &mut self,
        command: &'static [u8],
        names: &[&str],
        expected: usize,
    ) -> Result<(), ClientError> {
        let mut tx = self.inner.begin_exchange()?;
        let frame = frame_builder::cmd_args(command, names);
        tx.write_frame(frame).await?;

        let mut confirmed = 0;
        while confirmed < expected {
            match parse_push(tx.read_response().await?)? {
                Push::Message(msg) => {
                    if self.pending.len() >= MAX_PENDING_MESSAGES {
                        return Err(ClientError::Protocol(format!(
                            "pending pub/sub message buffer exceeded limit of {MAX_PENDING_MESSAGES}"
                        )));
                    }
                    self.pending.push_back(msg);
                }
                Push::Confirmation { kind, name, count } => {
                    self.subs.apply(kind, name, count);
                    confirmed += 1;
                }
            }
        }
        tx.commit();
        Ok(())
    }
}

#[derive(Debug, Default)]
struct SubscriptionState {
    /// Active exact channel subscriptions.
    channels: HashSet<Bytes>,
    /// Active glob pattern subscriptions.
    patterns: HashSet<Bytes>,
    /// Server-reported total active subscription count (channels + patterns).
    remaining: usize,
}

impl SubscriptionState {
    fn apply(&mut self, kind: ConfirmationKind, name: Option<Bytes>, count: usize) {
        if let Some(name) = name {
            match kind {
                ConfirmationKind::Subscribe => {
                    self.channels.insert(name);
                }
                ConfirmationKind::Unsubscribe => {
                    self.channels.remove(&name);
                }
                ConfirmationKind::PSubscribe => {
                    self.patterns.insert(name);
                }
                ConfirmationKind::PUnsubscribe => {
                    self.patterns.remove(&name);
                }
            }
        }
        self.remaining = count;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfirmationKind {
    Subscribe,
    Unsubscribe,
    PSubscribe,
    PUnsubscribe,
}

impl ConfirmationKind {
    fn from_bytes(tag: &[u8]) -> Option<Self> {
        match tag {
            b"subscribe" => Some(Self::Subscribe),
            b"unsubscribe" => Some(Self::Unsubscribe),
            b"psubscribe" => Some(Self::PSubscribe),
            b"punsubscribe" => Some(Self::PUnsubscribe),
            _ => None,
        }
    }
}

/// A frame pushed to a subscribed connection.
enum Push {
    Message(Message),
    /// A reply to `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, or `PUNSUBSCRIBE`:
    /// its kind, the channel or pattern it refers to (if any), and the
    /// remaining subscription count reported by the server.
    Confirmation {
        kind: ConfirmationKind,
        name: Option<Bytes>,
        count: usize,
    },
}

/// Sorts a pushed frame into a message (`message` or `pmessage`) or a
/// subscription confirmation. Returns `Err` for unexpected or malformed frames.
fn parse_push(frame: Frame) -> Result<Push, ClientError> {
    let elems = match frame {
        Frame::Array(e) => e,
        Frame::Error(e) => return Err(ClientError::Server(e)),
        other => {
            return Err(ClientError::Protocol(format!(
                "expected array push frame, got {other:?}"
            )));
        }
    };

    let len = elems.len();
    let mut iter = elems.into_iter();
    let (Some(kind_frame), Some(second), Some(third)) = (iter.next(), iter.next(), iter.next())
    else {
        return Err(ClientError::Protocol(format!(
            "push frame too short: {len} elements"
        )));
    };

    let kind = match kind_frame {
        Frame::Bulk(b) => b,
        Frame::Simple(s) => Bytes::from(s),
        other => {
            return Err(ClientError::Protocol(format!(
                "expected bulk/simple frame kind, got {other:?}"
            )));
        }
    };

    match kind.as_ref() {
        b"message" => {
            let channel = bulk_bytes(second, "message channel")?;
            let data = bulk_bytes(third, "message payload")?;
            Ok(Push::Message(Message {
                channel,
                data,
                pattern: None,
            }))
        }
        b"pmessage" => {
            let Some(fourth) = iter.next() else {
                return Err(ClientError::Protocol(
                    "pmessage frame has fewer than 4 elements".into(),
                ));
            };
            let pattern = bulk_bytes(second, "pmessage pattern")?;
            let channel = bulk_bytes(third, "pmessage channel")?;
            let data = bulk_bytes(fourth, "pmessage payload")?;
            Ok(Push::Message(Message {
                channel,
                data,
                pattern: Some(pattern),
            }))
        }
        other => {
            let Some(kind) = ConfirmationKind::from_bytes(other) else {
                return Err(ClientError::Protocol(format!(
                    "unexpected push frame kind: {:?}",
                    String::from_utf8_lossy(other)
                )));
            };
            let name = match second {
                Frame::Bulk(b) => Some(b),
                Frame::Null => None,
                other => {
                    return Err(ClientError::Protocol(format!(
                        "expected bulk or null for confirmation name, got {other:?}"
                    )));
                }
            };
            let count = match third {
                Frame::Integer(n) if n >= 0 => n as usize,
                other => {
                    return Err(ClientError::Protocol(format!(
                        "expected non-negative integer for subscription count, got {other:?}"
                    )));
                }
            };
            Ok(Push::Confirmation { kind, name, count })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::{Bytes, BytesMut};
    use ember_protocol::types::Frame;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{parse_push, ConfirmationKind, Message, Push, MAX_PENDING_MESSAGES};
    use crate::connection::{Client, ClientConfig, ClientError};

    fn bulk(b: &[u8]) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(b))
    }

    fn serialize(frame: &Frame) -> BytesMut {
        let mut buf = BytesMut::new();
        frame.serialize(&mut buf);
        buf
    }

    #[test]
    fn parse_push_handles_message_pmessage_and_confirmations() {
        let msg = parse_push(Frame::Array(vec![
            bulk(b"message"),
            bulk(b"news"),
            bulk(b"hello"),
        ]))
        .unwrap();
        match msg {
            Push::Message(m) => assert_eq!(
                m,
                Message {
                    channel: Bytes::from_static(b"news"),
                    data: Bytes::from_static(b"hello"),
                    pattern: None,
                }
            ),
            Push::Confirmation { .. } => panic!("expected message"),
        }

        let pmsg = parse_push(Frame::Array(vec![
            bulk(b"pmessage"),
            bulk(b"news:*"),
            bulk(b"news:tech"),
            bulk(b"rust"),
        ]))
        .unwrap();
        match pmsg {
            Push::Message(m) => assert_eq!(
                m,
                Message {
                    channel: Bytes::from_static(b"news:tech"),
                    data: Bytes::from_static(b"rust"),
                    pattern: Some(Bytes::from_static(b"news:*")),
                }
            ),
            Push::Confirmation { .. } => panic!("expected pmessage"),
        }

        let conf = parse_push(Frame::Array(vec![
            bulk(b"punsubscribe"),
            bulk(b"news:*"),
            Frame::Integer(1),
        ]))
        .unwrap();
        match conf {
            Push::Confirmation { kind, name, count } => {
                assert_eq!(kind, ConfirmationKind::PUnsubscribe);
                assert_eq!(name, Some(Bytes::from_static(b"news:*")));
                assert_eq!(count, 1);
            }
            Push::Message(_) => panic!("expected confirmation"),
        }

        assert!(matches!(
            parse_push(Frame::Array(vec![bulk(b"message"), bulk(b"only_two")])),
            Err(ClientError::Protocol(_))
        ));
        assert!(matches!(
            parse_push(Frame::Array(vec![
                bulk(b"pmessage"),
                bulk(b"p:*"),
                bulk(b"p:a")
            ])),
            Err(ClientError::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn partial_unsubscribe_and_into_client_cleanly_exit_sub_mode() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];

            // 1. SUBSCRIBE a b
            let _ = sock.read(&mut buf).await.unwrap();
            let mut out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"a"),
                Frame::Integer(1),
            ]));
            out.extend_from_slice(&serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"b"),
                Frame::Integer(2),
            ])));
            sock.write_all(&out).await.unwrap();

            // 2. PSUBSCRIBE p:*
            let _ = sock.read(&mut buf).await.unwrap();
            // Interleave a message before the confirmation to verify buffering.
            let mut out = serialize(&Frame::Array(vec![
                bulk(b"message"),
                bulk(b"a"),
                bulk(b"early"),
            ]));
            out.extend_from_slice(&serialize(&Frame::Array(vec![
                bulk(b"psubscribe"),
                bulk(b"p:*"),
                Frame::Integer(3),
            ])));
            sock.write_all(&out).await.unwrap();

            // 3. UNSUBSCRIBE a (still subscribed to b and p:*)
            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"unsubscribe"),
                bulk(b"a"),
                Frame::Integer(2),
            ]));
            sock.write_all(&out).await.unwrap();

            // 4. PUNSUBSCRIBE p:* (still subscribed to b)
            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"punsubscribe"),
                bulk(b"p:*"),
                Frame::Integer(1),
            ]));
            sock.write_all(&out).await.unwrap();

            // 5. into_client() sends UNSUBSCRIBE (empty) for remaining channel b;
            //    must NOT send PUNSUBSCRIBE because patterns is already empty.
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"*1\r\n$11\r\nUNSUBSCRIBE\r\n");
            let out = serialize(&Frame::Array(vec![
                bulk(b"unsubscribe"),
                bulk(b"b"),
                Frame::Integer(0),
            ]));
            sock.write_all(&out).await.unwrap();

            // 6. Normal command works after into_client()
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"*1\r\n$4\r\nPING\r\n");
            sock.write_all(b"+PONG\r\n").await.unwrap();
        });

        let client = Client::connect("127.0.0.1", port).await.unwrap();
        let mut sub = client.subscribe(&["a", "b"]).await.unwrap();
        assert_eq!(sub.subscription_count(), 2);

        sub.psubscribe(&["p:*"]).await.unwrap();
        assert_eq!(sub.subscription_count(), 3);

        // Interleaved message was preserved.
        let msg = sub.recv().await.unwrap();
        assert_eq!(msg.channel, Bytes::from_static(b"a"));
        assert_eq!(msg.data, Bytes::from_static(b"early"));

        // Partial channel unsubscribe leaves b and p:* active.
        sub.unsubscribe(&["a"]).await.unwrap();
        assert_eq!(sub.subscription_count(), 2);

        // Pattern unsubscribe leaves b active.
        sub.punsubscribe(&["p:*"]).await.unwrap();
        assert_eq!(sub.subscription_count(), 1);

        // into_client cleans up b and returns a working Client.
        let mut client = sub.into_client().await.unwrap();
        client.ping().await.unwrap();
    }

    #[test]
    fn parse_push_rejects_unknown_tags_and_invalid_confirmation_fields() {
        // Unknown 3-element array tag must NOT be silently accepted as a Confirmation.
        for bad_tag in [b"unknown".as_slice(), b"pong", b"smessage", b"SUBSCRIBE"] {
            assert!(
                matches!(
                    parse_push(Frame::Array(vec![
                        bulk(bad_tag),
                        bulk(b"ch"),
                        Frame::Integer(1),
                    ])),
                    Err(ClientError::Protocol(_))
                ),
                "tag {:?} should be rejected",
                String::from_utf8_lossy(bad_tag)
            );
        }

        // All four canonical confirmation tags are accepted, including Null channel name.
        for tag in [
            b"subscribe".as_slice(),
            b"unsubscribe",
            b"psubscribe",
            b"punsubscribe",
        ] {
            let conf = parse_push(Frame::Array(vec![
                bulk(tag),
                Frame::Null,
                Frame::Integer(0),
            ]))
            .unwrap();
            assert!(matches!(
                conf,
                Push::Confirmation {
                    name: None,
                    count: 0,
                    ..
                }
            ));
        }

        // Invalid name or negative/non-integer count in a confirmation is rejected.
        assert!(matches!(
            parse_push(Frame::Array(vec![
                bulk(b"subscribe"),
                Frame::Integer(99),
                Frame::Integer(1),
            ])),
            Err(ClientError::Protocol(_))
        ));
        assert!(matches!(
            parse_push(Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"ch"),
                Frame::Integer(-1),
            ])),
            Err(ClientError::Protocol(_))
        ));
        assert!(matches!(
            parse_push(Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"ch"),
                bulk(b"1"),
            ])),
            Err(ClientError::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn send_and_confirm_caps_pending_messages_and_marks_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];

            // Confirm initial SUBSCRIBE a.
            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"a"),
                Frame::Integer(1),
            ]));
            sock.write_all(&out).await.unwrap();

            // Read SUBSCRIBE b, then flood MAX_PENDING_MESSAGES + 1 messages without confirming.
            let _ = sock.read(&mut buf).await.unwrap();
            let msg_bytes = serialize(&Frame::Array(vec![
                bulk(b"message"),
                bulk(b"a"),
                bulk(b"flood"),
            ]));
            let mut batch = BytesMut::with_capacity(msg_bytes.len() * 64);
            for i in 0..=MAX_PENDING_MESSAGES {
                batch.extend_from_slice(&msg_bytes);
                if batch.len() >= 16 * 1024 || i == MAX_PENDING_MESSAGES {
                    if sock.write_all(&batch).await.is_err() {
                        break;
                    }
                    batch.clear();
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let client = Client::connect("127.0.0.1", port).await.unwrap();
        let mut sub = client.subscribe(&["a"]).await.unwrap();
        assert!(!sub.is_broken());

        let err = sub.subscribe(&["b"]).await.unwrap_err();
        assert!(
            matches!(err, ClientError::Protocol(_)),
            "expected Protocol error on pending overflow, got {err:?}"
        );
        assert!(sub.is_broken());
        assert!(matches!(sub.recv().await, Err(ClientError::Disconnected)));
        assert!(matches!(
            sub.subscribe(&["c"]).await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn send_and_confirm_enforces_read_timeout_and_marks_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];

            // Confirm initial SUBSCRIBE a.
            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"a"),
                Frame::Integer(1),
            ]));
            sock.write_all(&out).await.unwrap();

            // Accept SUBSCRIBE b and stall forever.
            let _ = sock.read(&mut buf).await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let cfg = ClientConfig::new().with_read_timeout(Some(Duration::from_millis(60)));
        let client = Client::connect_with_config("127.0.0.1", port, &cfg)
            .await
            .unwrap();
        let mut sub = client.subscribe(&["a"]).await.unwrap();

        let err = sub.subscribe(&["b"]).await.unwrap_err();
        assert!(
            matches!(err, ClientError::Timeout),
            "expected Timeout, got {err:?}"
        );
        assert!(sub.is_broken());
        assert!(matches!(
            sub.into_client().await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn frame_error_during_multi_channel_subscribe_marks_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];

            // Confirm initial SUBSCRIBE a.
            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"a"),
                Frame::Integer(1),
            ]));
            sock.write_all(&out).await.unwrap();

            // SUBSCRIBE b c d -> confirm b, then send Error for c (and another Error for d).
            let _ = sock.read(&mut buf).await.unwrap();
            let mut out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"b"),
                Frame::Integer(2),
            ]));
            out.extend_from_slice(&serialize(&Frame::Error(
                "ERR max subscriptions per connection reached".into(),
            )));
            out.extend_from_slice(&serialize(&Frame::Error(
                "ERR max subscriptions per connection reached".into(),
            )));
            sock.write_all(&out).await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let client = Client::connect("127.0.0.1", port).await.unwrap();
        let mut sub = client.subscribe(&["a"]).await.unwrap();

        let err = sub.subscribe(&["b", "c", "d"]).await.unwrap_err();
        assert!(
            matches!(err, ClientError::Server(_)),
            "expected Server error, got {err:?}"
        );
        assert!(sub.is_broken());
        assert!(matches!(sub.recv().await, Err(ClientError::Disconnected)));
        assert!(matches!(
            sub.into_client().await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn cancelling_send_and_confirm_mid_confirmation_marks_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];

            // Confirm initial SUBSCRIBE a.
            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"a"),
                Frame::Integer(1),
            ]));
            sock.write_all(&out).await.unwrap();

            // Confirm b, then stall before confirming c.
            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"b"),
                Frame::Integer(2),
            ]));
            sock.write_all(&out).await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let client = Client::connect("127.0.0.1", port).await.unwrap();
        let mut sub = client.subscribe(&["a"]).await.unwrap();

        let cancelled =
            tokio::time::timeout(Duration::from_millis(30), sub.subscribe(&["b", "c"])).await;
        assert!(cancelled.is_err());
        assert!(sub.is_broken());
        assert!(matches!(sub.recv().await, Err(ClientError::Disconnected)));
        assert!(matches!(
            sub.into_client().await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn cancelling_recv_marks_broken() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];

            let _ = sock.read(&mut buf).await.unwrap();
            let out = serialize(&Frame::Array(vec![
                bulk(b"subscribe"),
                bulk(b"a"),
                Frame::Integer(1),
            ]));
            sock.write_all(&out).await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let client = Client::connect("127.0.0.1", port).await.unwrap();
        let mut sub = client.subscribe(&["a"]).await.unwrap();

        let cancelled = tokio::time::timeout(Duration::from_millis(30), sub.recv()).await;
        assert!(cancelled.is_err());
        assert!(sub.is_broken());
        assert!(matches!(sub.recv().await, Err(ClientError::Disconnected)));
        assert!(matches!(
            sub.into_client().await,
            Err(ClientError::Disconnected)
        ));
        server.abort();
    }
}
