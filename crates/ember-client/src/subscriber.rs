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
/// The underlying transport is consumed — create a separate [`Client`]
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
    /// Active exact channel subscriptions.
    channels: HashSet<Bytes>,
    /// Active glob pattern subscriptions.
    patterns: HashSet<Bytes>,
    /// Server-reported total active subscription count (channels + patterns).
    remaining: usize,
}

impl Subscriber {
    pub(crate) fn new(inner: Client) -> Self {
        Self {
            inner,
            pending: VecDeque::new(),
            channels: HashSet::new(),
            patterns: HashSet::new(),
            remaining: 0,
        }
    }

    /// Returns the total number of active channel and pattern subscriptions
    /// last reported by the server.
    pub fn subscription_count(&self) -> usize {
        self.remaining
    }

    /// Blocks until the next message arrives on any subscribed channel or
    /// pattern.
    ///
    /// Subscription confirmation frames are processed silently — only actual
    /// message frames are returned.
    pub async fn recv(&mut self) -> Result<Message, ClientError> {
        if let Some(msg) = self.pending.pop_front() {
            return Ok(msg);
        }
        loop {
            match parse_push(self.inner.read_message().await?)? {
                Push::Message(msg) => return Ok(msg),
                Push::Confirmation { kind, name, count } => {
                    self.apply_confirmation(kind.as_ref(), name, count);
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
            self.channels.len().max(1)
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
            self.patterns.len().max(1)
        } else {
            patterns.len()
        };
        self.send_and_confirm(b"PUNSUBSCRIBE", patterns, expected)
            .await
    }

    /// Unsubscribes from all remaining channels and patterns, then returns the
    /// underlying [`Client`] ready for normal request-response commands.
    pub async fn into_client(mut self) -> Result<Client, ClientError> {
        if !self.channels.is_empty() {
            self.unsubscribe(&[]).await?;
        }
        if !self.patterns.is_empty() {
            self.punsubscribe(&[]).await?;
        }
        Ok(self.inner)
    }

    /// Sends `command` with `names` and reads replies until `expected`
    /// confirmations have arrived. Messages that arrive in between are kept
    /// for [`recv`](Self::recv), so none is lost or taken for a confirmation.
    async fn send_and_confirm(
        &mut self,
        command: &'static [u8],
        names: &[&str],
        expected: usize,
    ) -> Result<(), ClientError> {
        let frame = frame_builder::cmd_args(command, names);
        self.inner.write_frame(frame).await?;

        let mut confirmed = 0;
        while confirmed < expected {
            match parse_push(self.inner.read_message().await?)? {
                Push::Message(msg) => self.pending.push_back(msg),
                Push::Confirmation { kind, name, count } => {
                    self.apply_confirmation(kind.as_ref(), name, count);
                    confirmed += 1;
                }
            }
        }
        Ok(())
    }

    fn apply_confirmation(&mut self, kind: &[u8], name: Option<Bytes>, count: Option<usize>) {
        match (kind, name) {
            (b"subscribe", Some(name)) => {
                self.channels.insert(name);
            }
            (b"unsubscribe", Some(name)) => {
                self.channels.remove(&name);
            }
            (b"psubscribe", Some(name)) => {
                self.patterns.insert(name);
            }
            (b"punsubscribe", Some(name)) => {
                self.patterns.remove(&name);
            }
            _ => {}
        }
        if let Some(remaining) = count {
            self.remaining = remaining;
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
        kind: Bytes,
        name: Option<Bytes>,
        count: Option<usize>,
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
        // subscribe / unsubscribe / psubscribe / punsubscribe confirmations
        _ => {
            let name = match second {
                Frame::Bulk(b) => Some(b),
                _ => None,
            };
            let count = match third {
                Frame::Integer(n) if n >= 0 => Some(n as usize),
                _ => None,
            };
            Ok(Push::Confirmation { kind, name, count })
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};
    use ember_protocol::types::Frame;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{parse_push, Message, Push};
    use crate::connection::{Client, ClientError};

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
                assert_eq!(kind, Bytes::from_static(b"punsubscribe"));
                assert_eq!(name, Some(Bytes::from_static(b"news:*")));
                assert_eq!(count, Some(1));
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
}
