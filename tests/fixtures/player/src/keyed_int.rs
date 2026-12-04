//! 仅 `p2-keyed-int-v1`：真实信封鉴权在业务解码和中性状态变更之前。
use super::{Player, log};
#[cfg(feature = "pgsql")]
use ace_api::pgsql::PgRoute;
use ace_api::{KvOperation, KvSources};
use ace_fixture_model::api_entry::{CONTRACT, KEY, KeyValue, READ_INPUT, WRITE_INPUT};
use ace_server_sdk::StartupInput;
use ace_server_sdk::{Handler, Incoming, State, Status, native::Entry};
#[cfg(feature = "pgsql")]
use std::sync::Arc;
use std::time::Instant;

pub(super) struct KeyedInt {
    input: Option<StartupInput>,
    started: Option<Instant>,
    sources: Option<KvSources>,
    backend: Backend,
}

enum Backend {
    Local(KeyValue),
    #[cfg(feature = "pgsql")]
    Pg(Option<Arc<PgRoute>>),
}

impl KeyedInt {
    pub(super) fn new(input: StartupInput) -> Self {
        Self {
            input: Some(input),
            started: None,
            sources: None,
            backend: Backend::Local(KeyValue::default()),
        }
    }

    #[cfg(feature = "pgsql")]
    pub(super) fn with_pg(input: StartupInput) -> Self {
        Self {
            input: Some(input),
            started: None,
            sources: None,
            backend: Backend::Pg(None),
        }
    }

    pub(super) fn starting(&mut self) {
        self.started = Some(Instant::now());
    }
}

pub(super) fn running(state: State<Player>) -> Option<Handler> {
    let (ctx, input, started) = state.with(|s| {
        let kv = s.keyed_int.as_mut()?;
        Some((s.ctx.clone(), kv.input.take()?, kv.started?))
    })?;
    Some(Box::pin(async move {
        #[cfg(feature = "pgsql")]
        if state.with(|s| {
            matches!(
                s.keyed_int.as_ref().map(|kv| &kv.backend),
                Some(Backend::Pg(_))
            )
        }) {
            install_pg(state, &ctx, input, started).await;
            return;
        }
        match CONTRACT.receive_sources(&ctx, input, started).await {
            Ok(map) => {
                let digest = map.digest().to_owned();
                let installed = state.with(|s| {
                    if let Some(kv) = s.keyed_int.as_mut()
                        && kv.sources.is_none()
                    {
                        kv.sources = Some(map);
                        return true;
                    }
                    false
                });
                if installed {
                    log(
                        &ctx,
                        &format!(
                            "kv-entry installed slot=a-kv boot={} digest={digest}",
                            ctx.boot()
                        ),
                    );
                }
            }
            Err(e) => log(&ctx, &format!("kv-entry install-closed status={}", e.0)),
        }
    }))
}

#[cfg(feature = "pgsql")]
async fn install_pg(
    state: State<Player>,
    ctx: &ace_server_sdk::Context,
    input: StartupInput,
    started: Instant,
) {
    match CONTRACT.receive_sources_with_pg(ctx, input, started).await {
        Ok((sources, route)) => {
            let digest = sources.digest().to_owned();
            let installed = state.with(|s| {
                if let Some(kv) = s.keyed_int.as_mut()
                    && let Backend::Pg(edge) = &mut kv.backend
                    && edge.is_none()
                    && kv.sources.is_none()
                {
                    *edge = Some(Arc::new(route));
                    kv.sources = Some(sources);
                    return true;
                }
                false
            });
            if installed {
                log(
                    ctx,
                    &format!(
                        "kv-entry pg-edge installed slot=a-kv boot={} digest={digest}",
                        ctx.boot()
                    ),
                );
            }
        }
        Err(e) => log(
            ctx,
            &format!("kv-entry pg-edge install-closed status={}", e.0),
        ),
    }
}

pub(super) fn handle(state: State<Player>, msg: Incoming) -> Handler {
    #[cfg(feature = "pgsql")]
    if let Some(pg) = state.with(|s| {
        let kv = s.keyed_int.as_ref()?;
        let Backend::Pg(route) = &kv.backend else {
            return None;
        };
        Some(
            route
                .as_ref()
                .zip(kv.sources.as_ref())
                .and_then(|(route, sources)| {
                    sources
                        .authorize(&msg)
                        .ok()
                        .map(|operation| (Arc::clone(route), operation))
                }),
        )
    }) {
        let (Some((route, operation)), Some(deadline)) = (pg, msg.deadline()) else {
            return msg.reject(Status::DENIED);
        };
        #[cfg(feature = "mac-pg-witness")]
        let (ctx, method) = {
            let ctx = state.with(|s| s.ctx.clone());
            let wire = msg.wire();
            let entry = match msg.entry() {
                Entry::Service => "service",
                Entry::Player { push_session } if push_session.is_none() => "player-none",
                Entry::Player { .. } => "player-push",
            };
            let host_us = deadline
                .saturating_duration_since(Instant::now())
                .as_micros();
            log(
                &ctx,
                &format!(
                    "p2-mac-kv received source={} entry={entry} wire={wire:?} host_us={host_us}",
                    msg.source().bits()
                ),
            );
            (ctx, wire.key)
        };
        return match operation {
            KvOperation::Read => msg.handle(READ_INPUT, move |q| async move {
                if q.key != KEY {
                    return Err(Status::PROTOCOL.into());
                }
                let call = route.read_until(deadline);
                #[cfg(feature = "mac-pg-witness")]
                let call = witness_pg_pending(&ctx, method, deadline, call);
                let row = call.await?;
                Ok(KeyValue {
                    value: row.value,
                    version: row.version,
                })
            }),
            KvOperation::Write => msg.handle(WRITE_INPUT, move |q| async move {
                if q.key != KEY {
                    return Err(Status::PROTOCOL.into());
                }
                let call = route.put_until(deadline, q.value);
                #[cfg(feature = "mac-pg-witness")]
                let call = witness_pg_pending(&ctx, method, deadline, call);
                let row = call.await?;
                Ok(KeyValue {
                    value: row.value,
                    version: row.version,
                })
            }),
        };
    }
    let (ctx, outcome, value) = state.with(|s| {
        let kv = s.keyed_int.as_ref();
        let outcome = kv
            .and_then(|kv| kv.sources.as_ref())
            .map(|m| m.authorize(&msg));
        (
            s.ctx.clone(),
            outcome,
            kv.and_then(local_value).unwrap_or_default(),
        )
    });
    let entry = match msg.entry() {
        Entry::Service => "service",
        Entry::Player { push_session } if push_session.is_none() => "player-none",
        Entry::Player { .. } => "player-push",
    };
    let wire = msg.wire();
    let [id, rev, options] = wire.codec;
    let verdict = match outcome {
        Some(Ok(KvOperation::Read)) => "read",
        Some(Ok(KvOperation::Write)) => "write",
        Some(Err(_)) => "denied",
        None => "closed",
    };
    log(
        &ctx,
        &format!(
            "kv-entry {verdict} source={} entry={entry} method={} codec={id}/{rev}/{options} value={} version={}",
            msg.source().bits(),
            wire.key,
            value.value,
            value.version
        ),
    );
    match outcome {
        Some(Ok(KvOperation::Read)) => msg.handle(READ_INPUT, move |q| async move {
            if q.key != KEY {
                return Err(Status::PROTOCOL.into());
            }
            state.with(|s| {
                s.keyed_int
                    .as_ref()
                    .and_then(local_value)
                    .ok_or(Status::DENIED.into())
            })
        }),
        Some(Ok(KvOperation::Write)) => msg.handle(WRITE_INPUT, move |q| async move {
            if q.key != KEY {
                return Err(Status::PROTOCOL.into());
            }
            let (before, after) = state.with(|s| {
                let kv = s.keyed_int.as_mut().ok_or(Status::DENIED)?;
                let value = match &mut kv.backend {
                    Backend::Local(value) => value,
                    #[cfg(feature = "pgsql")]
                    Backend::Pg(_) => return Err(Status::DENIED),
                };
                let before = *value;
                let version = before.version.checked_add(1).ok_or(Status::PROTOCOL)?;
                *value = KeyValue {
                    value: q.value,
                    version,
                };
                Ok::<_, Status>((before, *value))
            })?;
            log(
                &ctx,
                &format!(
                    "kv-entry applied key={KEY} before={}/{} after={}/{}",
                    before.value, before.version, after.value, after.version
                ),
            );
            Ok(after)
        }),
        _ => msg.reject(Status::DENIED),
    }
}

#[cfg(feature = "mac-pg-witness")]
async fn witness_pg_pending<T>(
    ctx: &ace_server_sdk::Context,
    method: u32,
    deadline: Instant,
    call: impl std::future::Future<Output = T>,
) -> T {
    let mut call = std::pin::pin!(call);
    let mut first = true;
    std::future::poll_fn(|cx| {
        let progress = call.as_mut().poll(cx);
        if first && progress.is_pending() {
            // PgRoute 第一次 Pending 只可能来自已提交的原 SDK call；不再 poll 一次取证。
            let now = Instant::now();
            let left = deadline.saturating_duration_since(now).as_micros();
            log(
                ctx,
                &format!("p2-mac-kv pg-pending api-method={method} remaining_us={left} at={now:?}"),
            );
        }
        first = false;
        progress
    })
    .await
}

fn local_value(kv: &KeyedInt) -> Option<KeyValue> {
    match &kv.backend {
        Backend::Local(value) => Some(*value),
        #[cfg(feature = "pgsql")]
        Backend::Pg(_) => None,
    }
}
