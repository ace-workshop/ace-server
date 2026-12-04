//! I 的固定 PostgreSQL 服务：同一 Actor 驱动内借池、处理协议和执行单键读写。
mod connect;
#[cfg(feature = "mac-witness")]
mod mac_witness;
mod sql;

use ace_api::pgsql::{PgOperation, PgSlot, PgSource};
use ace_role_pgsql::{
    IMPLEMENTATION, MAX_BUDGET_MS, PutOne, ReadOne, ValueVersion, put_one, read_one,
};
use ace_server_sdk::{
    AceCodec, ActorService, Context, Direction, Handler, Incoming, RpcMethod, StartupInput, State,
    Status, TypedRpcError,
    native::{Control, Descriptor, HostOp, Progress},
};
use connect::{Checkout, PgPool, PgPoolManager, VerifiedTls};
use serde::Deserialize;
use std::{
    future::{Future, poll_fn},
    os::fd::BorrowedFd,
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

const READ: RpcMethod<ReadOne, ValueVersion> =
    RpcMethod::call(read_one::<AceCodec>(), Direction::Receive);
const PUT: RpcMethod<PutOne, ValueVersion> =
    RpcMethod::call(put_one::<AceCodec>(), Direction::Receive);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    mode: String,
    dial_slot: u16,
    pool_connections: u16,
    request_limit_ms: u32,
    database: String,
    user: String,
    password_env: String,
    tls_name: String,
    ca_pem: String,
}
impl Config {
    fn parse(ctx: &Context, bytes: &[u8]) -> Result<Self, Status> {
        let config: Self =
            toml::from_str(std::str::from_utf8(bytes).map_err(|_| Status::PROTOCOL)?)
                .map_err(|_| Status::PROTOCOL)?;
        if config.dial_slot == 0
            || !(1..=ctx.limits().stream_tasks).contains(&u32::from(config.pool_connections))
            || !(1..=MAX_BUDGET_MS).contains(&config.request_limit_ms)
            || ![&config.database, &config.user]
                .into_iter()
                .all(|s| !s.is_empty() && s.len() <= 63 && !s.contains('\0'))
            || config.password_env.is_empty()
            || !config
                .password_env
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || config.ca_pem.len() > ctx.limits_codec().wire_bytes
        {
            return Err(Status::PROTOCOL);
        }
        Ok(config)
    }

    fn pool(self, ctx: &Context) -> Result<PgPool, Status> {
        let tls = VerifiedTls::new(self.tls_name, &self.ca_pem)?;
        // 只读部署者明确指定的进程内注入值；不查 DSN、PG 环境默认值、文件、钥匙串或系统信任库。
        let password = std::env::var_os(self.password_env).ok_or(Status::NOT_READY)?;
        let password = password.as_encoded_bytes();
        if password.is_empty() || password.len() > 1024 || password.contains(&0) {
            return Err(Status::PROTOCOL);
        }
        let mut pg = tokio_postgres::Config::new();
        pg.user(&self.user)
            .dbname(&self.database)
            .password(password);
        PgPoolManager::pool(
            ctx.clone(),
            self.dial_slot,
            self.pool_connections.into(),
            pg,
            tls,
        )
    }
}

/// 仅原启动槽 V1 可构造；未装入准确 KV 来源及可信配置时不借池、不拨出。
pub struct Pgsql {
    ctx: Context,
    slot: PgSlot,
    pending: Option<(StartupInput, Config)>,
    started: Option<Instant>,
    installed: Option<(PgSource, PgPool)>,
    limit_ms: u32,
}
impl ActorService for Pgsql {
    const DESCRIPTOR: Descriptor = Descriptor::new(
        IMPLEMENTATION,
        env!("CARGO_PKG_VERSION"),
        &[READ.descriptor(), PUT.descriptor()],
    );

    fn create(_: Context, _: &[u8]) -> Result<Self, Status> {
        Err(Status::DENIED)
    }

    fn create_with_startup_input(
        ctx: Context,
        config: &[u8],
        fd: BorrowedFd<'_>,
    ) -> Result<Self, Status> {
        let config = Config::parse(&ctx, config)?;
        Ok(Self {
            ctx,
            slot: PgSlot::try_from(config.mode.as_str())?,
            limit_ms: config.request_limit_ms,
            pending: Some((StartupInput::copy_from(fd)?, config)),
            started: None,
            installed: None,
        })
    }

    fn control(&mut self, op: Control<'_>) -> Progress {
        Progress::idle(match op {
            Control::Prepare(_) => Status::OK,
            Control::Start(_) => {
                self.started = Some(Instant::now());
                Status::OK
            }
            _ => Status::NOT_READY,
        })
    }

    fn running(state: State<Self>) -> Option<Handler> {
        let (ctx, slot, (input, config), started) =
            state.with(|s| Some((s.ctx.clone(), s.slot, s.pending.take()?, s.started?)))?;
        Some(Box::pin(async move {
            let install = async {
                let source = PgSource::receive(slot, &ctx, input, started).await?;
                let pool = config.pool(&ctx)?;
                Ok::<_, Status>((source, pool))
            }
            .await;
            match install {
                Ok((source, pool)) => {
                    let installed = format!(
                        "pg-entry installed slot={} boot={} digest={}",
                        slot.alias(),
                        ctx.boot(),
                        source.digest()
                    );
                    state.with(|s| s.installed = Some((source, pool)));
                    log(&ctx, &installed);
                    #[cfg(feature = "mac-witness")]
                    if mac_witness::observes_slot(slot) {
                        mac_witness::installed(&ctx);
                    }
                }
                Err(status) => log(
                    &ctx,
                    &format!("pg-entry install-closed status={}", status.0),
                ),
            }
        }))
    }

    fn handle(state: State<Self>, msg: Incoming) -> Handler {
        let accepted = Instant::now();
        let found = state.with(|s| {
            let (source, pool) = s.installed.as_ref().ok_or(Status::DENIED)?;
            Ok::<_, Status>((
                source.authorize(&msg)?,
                s.ctx.clone(),
                pool.clone(),
                s.limit_ms,
            ))
        });
        let (Ok((op, ctx, pool, limit)), Some(host_deadline)) = (found, msg.deadline()) else {
            return msg.reject(Status::DENIED);
        };
        log(
            &ctx,
            &format!(
                "pg-entry {} source={} entry=service method={}",
                match op {
                    PgOperation::Read => "read-one",
                    PgOperation::Put => "put-one",
                },
                msg.source().bits(),
                msg.wire().key
            ),
        );
        #[cfg(feature = "mac-witness")]
        let witness = state
            .with(|s| mac_witness::observes_slot(s.slot))
            .then(|| mac_witness::Request::accepted(&ctx, &msg, accepted, host_deadline));
        match op {
            PgOperation::Read => msg.handle(READ, move |q| async move {
                let deadline = request_deadline(accepted, host_deadline, q.budget_ms, limit)?;
                execute(
                    ctx,
                    pool,
                    deadline,
                    sql::Work::Read,
                    #[cfg(feature = "mac-witness")]
                    witness.map(|w| w.with_budget(q.budget_ms, deadline)),
                )
                .await
            }),
            PgOperation::Put => msg.handle(PUT, move |q| async move {
                let deadline = request_deadline(accepted, host_deadline, q.budget_ms, limit)?;
                execute(
                    ctx,
                    pool,
                    deadline,
                    sql::Work::Put(q.value),
                    #[cfg(feature = "mac-witness")]
                    witness.map(|w| w.with_budget(q.budget_ms, deadline)),
                )
                .await
            }),
        }
    }

    fn cancel(&mut self) {
        // SDK 已先取消借户和 Connection；不再 poll 普通任务或等数据库收尾。
        if let Some((_, pool)) = self.installed.take() {
            pool.close();
        }
        drop(self.pending.take());
    }
}

fn log(ctx: &Context, text: &str) {
    ctx.command(HostOp::Log(0, text.into()));
}

fn request_deadline(
    accepted: Instant,
    host: Instant,
    budget_ms: u32,
    limit_ms: u32,
) -> Result<Instant, Status> {
    if !(1..=MAX_BUDGET_MS).contains(&budget_ms) {
        return Err(Status::PROTOCOL);
    }
    Ok(host.min(accepted + Duration::from_millis(budget_ms.min(limit_ms).into())))
}

fn remaining_ms(at: Instant) -> Result<u64, Status> {
    let ms = at.saturating_duration_since(Instant::now()).as_millis();
    if ms == 0 {
        Err(Status::TIMEOUT)
    } else {
        u64::try_from(ms).map_err(|_| Status::PROTOCOL)
    }
}

async fn execute(
    ctx: Context,
    pool: PgPool,
    deadline: Instant,
    work: sql::Work,
    #[cfg(feature = "mac-witness")] mut witness: Option<mac_witness::Request>,
) -> Result<ValueVersion, TypedRpcError> {
    // 原 driver 即使不再 poll 而直接 Cancel/drop，也尝试记录一次未知；只按原键查权威库。
    let mut commit = sql::CommitAttempt::new(|| log(&ctx, "pg-entry put-one commit-unconfirmed"));
    let result = within_deadline(&ctx, deadline, async {
        #[cfg(feature = "mac-witness")]
        let mut lease = match witness.as_mut() {
            Some(record) => record.borrow(&pool).await?,
            None => Checkout::borrow(&pool).await?,
        };
        #[cfg(not(feature = "mac-witness"))]
        let mut lease = Checkout::borrow(&pool).await?;
        #[cfg(feature = "mac-witness")]
        let lease_id = witness.as_ref().and_then(|_| lease.id());
        let session = lease.session(pool.manager(), deadline).await?;
        #[cfg(feature = "mac-witness")]
        if let (Some(record), Some(id)) = (witness.as_ref(), lease_id) {
            record.session(id);
            if matches!(work, sql::Work::Put(_)) {
                session.witness_commit_close(record.commit_close(id));
            }
        }
        let result = sql::execute(session, work, deadline, &mut commit).await?;
        remaining_ms(deadline)?;
        lease.completed();
        Ok(result)
    })
    .await;
    #[cfg(feature = "mac-witness")]
    if let Some(record) = witness {
        record.finished(&result);
    }
    if commit.is_unconfirmed() {
        return Err(Status::UNREACHABLE.into());
    }
    Ok(result?)
}

async fn within_deadline<T>(
    ctx: &Context,
    deadline: Instant,
    operation: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let mut timer = ctx.timer(remaining_ms(deadline)?, 0)?;
    let mut expiry = pin!(timer.tick());
    let mut work = pin!(operation);
    poll_fn(|cx| {
        remaining_ms(deadline)?;
        if let Poll::Ready(tick) = expiry.as_mut().poll(cx) {
            tick?;
            return Poll::Ready(Err(Status::TIMEOUT));
        }
        work.as_mut().poll(cx)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pg_deadline_intersects_acceptance_budget_with_host_and_deployment_limit() {
        let accepted = Instant::now();
        let at = |ms| accepted + Duration::from_millis(ms);
        assert_eq!(request_deadline(accepted, at(400), 1000, 5000), Ok(at(400)));
        assert_eq!(
            request_deadline(accepted, at(1500), 1000, 5000),
            Ok(at(1000))
        );
        assert_eq!(request_deadline(accepted, at(1500), 1000, 400), Ok(at(400)));
        assert_eq!(
            request_deadline(accepted, at(1500), 0, 5000),
            Err(Status::PROTOCOL)
        );
    }
}
