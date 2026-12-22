//! Pub/sub command handlers for the gRPC service.

use std::sync::Arc;

use bytes::Bytes;
use ember_protocol::Command;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::pubsub::Subscriber;

use super::{proto, reply, session_of, EmberService};

pub(super) async fn publish(
    svc: &EmberService,
    request: Request<proto::PublishRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::Publish {
            channel: r.channel,
            message: Bytes::from(r.message),
        })
        .await?;
    reply::int_response(frame)
}

pub(super) async fn subscribe(
    svc: &EmberService,
    request: Request<proto::SubscribeRequest>,
) -> Result<Response<ReceiverStream<Result<proto::SubscribeEvent, Status>>>, Status> {
    let mut session = session_of(&request);
    let r = request.get_ref();
    if !r.channels.is_empty() {
        svc.authorize(
            &request,
            &Command::Subscribe {
                channels: r.channels.clone(),
            },
        )?;
    }
    if !r.patterns.is_empty() {
        svc.authorize(
            &request,
            &Command::PSubscribe {
                patterns: r.patterns.clone(),
            },
        )?;
    }
    let req = request.into_inner();
    if req.channels.is_empty() && req.patterns.is_empty() {
        return Err(Status::invalid_argument(
            "at least one channel or pattern required",
        ));
    }

    let total_subs = req.channels.len().saturating_add(req.patterns.len());
    if total_subs > svc.ctx.limits.max_subscriptions_per_conn {
        return Err(Status::invalid_argument(format!(
            "too many subscriptions ({total_subs}), max {}",
            svc.ctx.limits.max_subscriptions_per_conn
        )));
    }

    let max_channel_len = svc
        .ctx
        .limits
        .max_key_len
        .min(crate::validation::MAX_CHANNEL_LEN);
    for ch in &req.channels {
        if ch.len() > max_channel_len {
            return Err(Status::invalid_argument(format!(
                "channel too long ({} bytes), max {max_channel_len}",
                ch.len()
            )));
        }
    }

    for pat in &req.patterns {
        if pat.len() > svc.ctx.limits.max_pattern_len {
            return Err(Status::invalid_argument(format!(
                "pattern too long ({} bytes), max {}",
                pat.len(),
                svc.ctx.limits.max_pattern_len
            )));
        }
    }

    let (tx, rx) = tokio::sync::mpsc::channel(256);

    let mut subs = Subscriber::new(Arc::clone(&svc.pubsub));
    for ch in &req.channels {
        subs.subscribe(ch);
    }
    for pat in &req.patterns {
        if !subs.psubscribe(pat) {
            return Err(Status::invalid_argument(format!(
                "pattern too long ({} bytes)",
                pat.len()
            )));
        }
    }

    let ctx = Arc::clone(&svc.ctx);
    tokio::spawn(async move {
        let shutdown = ctx.wait_shutdown();
        tokio::pin!(shutdown);
        loop {
            // A client disconnect or server shutdown ends the stream even on a
            // channel that never receives a message. Dropping `subs` releases
            // its subscriptions.
            let msg = tokio::select! {
                biased;
                _ = tx.closed() => break,
                _ = &mut shutdown => {
                    super::send_shutdown_status(&tx, &ctx).await;
                    break;
                }
                msg = subs.recv() => msg,
            };
            // Stop delivering to a user that was deleted, disabled, or lost
            // permission on a subscribed channel/pattern (matching RESP).
            if !session.check_subscriptions(&ctx, &subs) {
                let revoked = tx.send(Err(Status::permission_denied(
                    "NOPERM permissions revoked for active subscription",
                )));
                tokio::select! {
                    biased;
                    _ = &mut shutdown => {
                        super::send_shutdown_status(&tx, &ctx).await;
                    }
                    _ = revoked => {}
                }
                break;
            }
            let event = proto::SubscribeEvent {
                kind: if msg.pattern.is_some() {
                    "pmessage"
                } else {
                    "message"
                }
                .to_string(),
                channel: msg.channel.to_string(),
                data: msg.data.to_vec(),
                pattern: msg.pattern.as_deref().map(str::to_owned),
            };
            let sent = tokio::select! {
                biased;
                _ = &mut shutdown => {
                    super::send_shutdown_status(&tx, &ctx).await;
                    false
                }
                res = tx.send(Ok(event)) => res.is_ok(),
            };
            if !sent {
                break;
            }
        }
    });

    Ok(Response::new(ReceiverStream::new(rx)))
}

pub(super) async fn pub_sub_channels(
    svc: &EmberService,
    request: Request<proto::PubSubChannelsRequest>,
) -> Result<Response<proto::KeysResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::PubSubChannels { pattern: r.pattern })
        .await?;
    reply::keys_response(frame)
}

pub(super) async fn pub_sub_num_sub(
    svc: &EmberService,
    request: Request<proto::PubSubNumSubRequest>,
) -> Result<Response<proto::PubSubNumSubResponse>, Status> {
    let frame = svc
        .call(request, |r| Command::PubSubNumSub {
            channels: r.channels,
        })
        .await?;
    let counts = reply::pairs(frame)?
        .into_iter()
        .map(|(channel, count)| {
            Ok(proto::ChannelCount {
                channel: reply::string(channel)?,
                count: reply::int(count)?,
            })
        })
        .collect::<Result<_, Status>>()?;
    Ok(Response::new(proto::PubSubNumSubResponse { counts }))
}

pub(super) async fn pub_sub_num_pat(
    svc: &EmberService,
    request: Request<proto::PubSubNumPatRequest>,
) -> Result<Response<proto::IntResponse>, Status> {
    let frame = svc.call(request, |_| Command::PubSubNumPat).await?;
    reply::int_response(frame)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ember_core::Engine;
    use tokio::sync::watch;
    use tokio_stream::StreamExt;
    use tonic::Code;

    use crate::acl::{Acl, AclState};
    use crate::pubsub::PubSubManager;
    use crate::server::ServerContext;
    use crate::session::Session;
    use crate::slowlog::{SlowLog, SlowLogConfig};

    use super::*;

    #[tokio::test]
    async fn subscribe_ends_promptly_on_phase1_shutdown() {
        let acl = Arc::new(Acl::new(AclState::new(None)));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx = ServerContext::test_with_shutdown(acl, shutdown_rx, shard_shutdown_rx);
        let engine = Engine::new(1);
        let slow_log = Arc::new(SlowLog::new(SlowLogConfig::default()));
        let pubsub = Arc::new(PubSubManager::new());
        let svc = EmberService::new(engine, Arc::clone(&ctx), slow_log, Arc::clone(&pubsub));

        let mut req = Request::new(proto::SubscribeRequest {
            channels: vec!["updates".into()],
            patterns: vec![],
        });
        req.extensions_mut().insert(Session::new(&ctx));

        let mut stream = subscribe(&svc, req).await.unwrap().into_inner();
        assert!(pubsub.has_subscribers());

        shutdown_tx.send(true).unwrap();

        let item = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("subscribe stream stalled on shutdown")
            .expect("expected shutdown status before stream close");
        let status = item.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(
            status.message().contains("shutting down"),
            "unexpected status: {status:?}"
        );

        let end = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("subscribe stream did not close after shutdown status");
        assert!(end.is_none());
        assert!(!pubsub.has_subscribers());
    }

    #[tokio::test]
    async fn slow_subscriber_acl_revocation_does_not_stall_phase1_shutdown() {
        let mut acl_state = AclState::new(None);
        acl_state
            .set_user(
                "sub",
                &[
                    "on".into(),
                    ">pw".into(),
                    "+subscribe".into(),
                    "&news".into(),
                ],
            )
            .unwrap();
        let acl = Arc::new(Acl::new(acl_state));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx =
            ServerContext::test_with_shutdown(Arc::clone(&acl), shutdown_rx, shard_shutdown_rx);
        let engine = Engine::new(1);
        let slow_log = Arc::new(SlowLog::new(SlowLogConfig::default()));
        let pubsub = Arc::new(PubSubManager::new());
        let svc = EmberService::new(engine, Arc::clone(&ctx), slow_log, Arc::clone(&pubsub));

        let audit = crate::session::AclAuditContext {
            ctx: &ctx,
            context: "grpc",
            client_id: 0,
            peer_addr: crate::session::PeerAddr::Socket(None),
        };
        let session = Session::login_audited("sub", "pw", audit).unwrap();
        let mut req = Request::new(proto::SubscribeRequest {
            channels: vec!["news".into()],
            patterns: vec![],
        });
        req.extensions_mut().insert(session);

        let _stream = subscribe(&svc, req).await.unwrap().into_inner();
        assert!(pubsub.has_subscribers());

        // Fill the 256-slot outbound mpsc channel without reading from `_stream`.
        for i in 0..256 {
            pubsub.publish("news", Bytes::from(format!("msg-{i}")));
        }
        // Let the subscriber task drain those 256 messages into `tx`.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Revoke the user's channel permissions and publish one more message so
        // the task hits the ACL-revocation `tx.send(...)` while `tx` is full.
        crate::acl::run_admin_command(
            &acl,
            Command::AclSetUser {
                username: "sub".into(),
                rules: vec!["resetchannels".into()],
            },
        );
        pubsub.publish("news", Bytes::from_static(b"trigger-revoke"));
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Phase-1 shutdown must unblock the stalled revocation send promptly.
        shutdown_tx.send(true).unwrap();

        let wait_unsub = async {
            while pubsub.has_subscribers() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(1), wait_unsub)
            .await
            .expect("slow subscriber stalled in ACL revocation past phase-1 shutdown");
    }

    #[tokio::test]
    async fn full_buffer_subscriber_delivers_shutdown_status_when_draining() {
        let acl = Arc::new(Acl::new(AclState::new(None)));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_shard_shutdown_tx, shard_shutdown_rx) = watch::channel(false);
        let ctx = ServerContext::test_with_shutdown(acl, shutdown_rx, shard_shutdown_rx);
        let engine = Engine::new(1);
        let slow_log = Arc::new(SlowLog::new(SlowLogConfig::default()));
        let pubsub = Arc::new(PubSubManager::new());
        let svc = EmberService::new(engine, Arc::clone(&ctx), slow_log, Arc::clone(&pubsub));

        let mut req = Request::new(proto::SubscribeRequest {
            channels: vec!["burst".into()],
            patterns: vec![],
        });
        req.extensions_mut().insert(Session::new(&ctx));

        let mut stream = subscribe(&svc, req).await.unwrap().into_inner();
        for i in 0..257 {
            pubsub.publish("burst", Bytes::from(format!("m-{i}")));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Trigger phase-1 shutdown while the outbound channel is completely full.
        shutdown_tx.send(true).unwrap();

        // Drain the buffered events: the stream must still end with Unavailable.
        let mut saw_unavailable = false;
        while let Some(item) = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("subscriber stream stalled while draining")
        {
            if let Err(status) = item {
                assert_eq!(status.code(), Code::Unavailable);
                assert!(status.message().contains("shutting down"), "{status:?}");
                saw_unavailable = true;
            }
        }
        assert!(
            saw_unavailable,
            "expected Status::unavailable after draining full subscribe buffer"
        );
    }
}
