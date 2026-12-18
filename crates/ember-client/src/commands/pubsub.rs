//! Pub/sub commands (`PUBLISH`, `PUBSUB`, `SUBSCRIBE`, `PSUBSCRIBE`).

use bytes::Bytes;

use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder::{self, Cmd};
use crate::subscriber::Subscriber;

impl Client {
    /// Publishes `message` to `channel`. Returns the number of subscribers
    /// that received the message.
    pub async fn publish(
        &mut self,
        channel: &str,
        message: impl AsRef<[u8]>,
    ) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd3(b"PUBLISH", channel, message))
            .await?;
        decode::integer(frame)
    }

    /// Returns the names of active pub/sub channels. Pass `Some(pattern)` to
    /// filter by glob, or `None` for all channels.
    pub async fn pubsub_channels(
        &mut self,
        pattern: Option<&str>,
    ) -> Result<Vec<Bytes>, ClientError> {
        let mut cmd = Cmd::with_capacity(b"PUBSUB", 1 + usize::from(pattern.is_some()))
            .static_arg(b"CHANNELS");
        if let Some(p) = pattern {
            cmd = cmd.arg(p);
        }
        decode::bytes_vec(self.send_frame(cmd.build()).await?)
    }

    /// Returns the subscriber counts for the given channels as
    /// `(channel, count)` pairs.
    pub async fn pubsub_numsub(
        &mut self,
        channels: &[&str],
    ) -> Result<Vec<(Bytes, i64)>, ClientError> {
        let cmd = Cmd::with_capacity(b"PUBSUB", 1 + channels.len())
            .static_arg(b"NUMSUB")
            .args(channels)
            .build();
        decode::numsub_pairs(self.send_frame(cmd).await?)
    }

    /// Returns the number of active pattern subscriptions across all clients.
    pub async fn pubsub_numpat(&mut self) -> Result<i64, ClientError> {
        let cmd = Cmd::with_capacity(b"PUBSUB", 1)
            .static_arg(b"NUMPAT")
            .build();
        decode::integer(self.send_frame(cmd).await?)
    }

    /// Puts the connection into subscriber mode on `channels`.
    ///
    /// The connection is consumed and a [`Subscriber`] is returned. Use a
    /// separate [`Client`] for regular commands while subscribed, or call
    /// [`Subscriber::into_client`] to reclaim the connection later.
    pub async fn subscribe(self, channels: &[&str]) -> Result<Subscriber, ClientError> {
        if channels.is_empty() {
            return Err(ClientError::InvalidArgument(
                "subscribe requires at least one channel".into(),
            ));
        }
        let mut subscriber = Subscriber::new(self);
        subscriber.subscribe(channels).await?;
        Ok(subscriber)
    }

    /// Same as [`subscribe`](Self::subscribe) but subscribes to glob patterns
    /// with `PSUBSCRIBE`.
    pub async fn psubscribe(self, patterns: &[&str]) -> Result<Subscriber, ClientError> {
        if patterns.is_empty() {
            return Err(ClientError::InvalidArgument(
                "psubscribe requires at least one pattern".into(),
            ));
        }
        let mut subscriber = Subscriber::new(self);
        subscriber.psubscribe(patterns).await?;
        Ok(subscriber)
    }
}
