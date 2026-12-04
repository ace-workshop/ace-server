//! 仅 I 夹具的 a-kv→PG 边；启动交接、选路与入站验证共用同一组静态声明。
use crate::{
    KvContract, KvSources,
    deployment::{installation, row_at, wire_fields},
};
use ace_role_pgsql::{
    IMPLEMENTATION, MAX_BUDGET_MS, PutOne, ReadOne, ValueVersion, put_one, read_one,
};
use ace_server_sdk::{
    AceCodec, Context, Direction, Incoming, RpcMethod, ServiceAddress, StartupInput, Status,
    TypedRpcError,
    native::{Entry, Method, WireContract},
};
use std::time::{Duration, Instant};

const KV_NODE: u16 = 21001;
const PG_REMOTE_NODE: u16 = 21002;
const KV_ALIAS: &str = "a-kv";
const KV_IMPLEMENTATION: &str = "example.player";
const READ: RpcMethod<ReadOne, ValueVersion> =
    RpcMethod::call(read_one::<AceCodec>(), Direction::Send);
const PUT: RpcMethod<PutOne, ValueVersion> =
    RpcMethod::call(put_one::<AceCodec>(), Direction::Send);

/// KV opt-in 库的固定只读下跳声明。
pub const PG_READ_OUT: Method = READ.descriptor();
/// KV opt-in 库的固定事务下跳声明。
pub const PG_PUT_OUT: Method = PUT.descriptor();

/// 本次 I 只安装其中一个原启动槽；不以别名查找目标。
#[derive(Clone, Copy)]
pub enum PgSlot {
    /// Mac 同机 I。
    Local,
    /// 两机 I 的远端 PG 槽。
    Remote,
}
impl PgSlot {
    /// 交接使用的原槽名。
    pub const fn alias(self) -> &'static str {
        match self {
            Self::Local => "a-pg",
            Self::Remote => "b-pg",
        }
    }
    const fn node(self) -> u16 {
        match self {
            Self::Local => KV_NODE,
            Self::Remote => PG_REMOTE_NODE,
        }
    }
}
impl TryFrom<&str> for PgSlot {
    type Error = Status;
    fn try_from(slot: &str) -> Result<Self, Status> {
        match slot {
            "a-pg" => Ok(Self::Local),
            "b-pg" => Ok(Self::Remote),
            _ => Err(Status::DENIED),
        }
    }
}

/// 从原 V1 读端装入的一条 KV 出站边，不借用别名，也不能选目标或方法。
pub struct PgRoute {
    ctx: Context,
    target: ServiceAddress,
}

impl PgRoute {
    /// 按上游原截止读取权威键。
    /// # Errors
    /// 已耗尽截止或固定 RPC 失败时原样返回，不回落到内存。
    pub async fn read_until(&self, deadline: Instant) -> Result<ValueVersion, TypedRpcError> {
        let (deadline, budget_ms) = bounded_budget(deadline)?;
        Ok(*self
            .ctx
            .call_until(
                READ,
                self.target,
                ReadOne { budget_ms },
                deadline,
                PG_READ_OUT.max_reply_bytes,
            )?
            .await?)
    }

    /// 按上游原截止更新权威键，未取得成功响应不能断定未写。
    /// # Errors
    /// 提交或完成失败时不重试；未确认的写只能用原键查询同一权威库。
    pub async fn put_until(
        &self,
        deadline: Instant,
        value: i32,
    ) -> Result<ValueVersion, TypedRpcError> {
        let (deadline, budget_ms) = bounded_budget(deadline)?;
        Ok(*self
            .ctx
            .call_until(
                PUT,
                self.target,
                PutOne { budget_ms, value },
                deadline,
                PG_PUT_OUT.max_reply_bytes,
            )?
            .await?)
    }
}

fn bounded_budget(deadline: Instant) -> Result<(Instant, u32), Status> {
    let now = Instant::now();
    let deadline = deadline.min(now + Duration::from_millis(MAX_BUDGET_MS.into()));
    let ms = deadline.saturating_duration_since(now).as_millis();
    let ms = u32::try_from(ms).map_err(|_| Status::PROTOCOL)?;
    if ms == 0 {
        return Err(Status::TIMEOUT);
    }
    Ok((deadline, ms))
}

impl KvContract {
    /// 以一份 V1 交接同时固定原三条 API 入边及唯一 PG 下跳；纯本机夹具仍走 `receive_sources`。
    /// # Errors
    /// 缺、错或多出任一原边时全部拒装，不回退本机内存夹具。
    pub async fn receive_sources_with_pg(
        self,
        ctx: &Context,
        input: StartupInput,
        started: Instant,
    ) -> Result<(KvSources, PgRoute), Status> {
        self.check()?;
        if ctx.address().node().get() != KV_NODE {
            return Err(Status::DENIED);
        }
        let bytes = input.receive(ctx, started).await?;
        let (sources, mut lines) = self.parse_sources(ctx, &bytes)?;
        let slot = lines
            .clone()
            .next()
            .and_then(|s| s.split(' ').nth(1))
            .ok_or(Status::DENIED)?;
        let slot = PgSlot::try_from(slot)?;
        let target = pg_edge(
            &mut lines,
            ctx.address(),
            ctx.boot(),
            "to",
            slot.alias(),
            IMPLEMENTATION,
            slot.node(),
        )?;
        if sources.has_source(target) {
            return Err(Status::DENIED);
        }
        Ok((
            sources,
            PgRoute {
                ctx: ctx.clone(),
                target,
            },
        ))
    }
}

/// PG 入站鉴权成功后才选择的固定动作。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PgOperation {
    /// `read-one`。
    Read,
    /// `put-one`。
    Put,
}

/// PG 启动时钉住的唯一 KV 源和完整交接摘要。
pub struct PgSource {
    source: ServiceAddress,
    digest: String,
}
impl PgSource {
    /// 只从本次所选 PG 原槽的管道安装精确的 `a-kv` 和两个完整 wire 契约。
    /// # Errors
    /// 不完整、过期、错槽、身份/契约不符时不授予任何方法。
    pub async fn receive(
        slot: PgSlot,
        ctx: &Context,
        input: StartupInput,
        started: Instant,
    ) -> Result<Self, Status> {
        if ctx.address().node().get() != slot.node() {
            return Err(Status::DENIED);
        }
        let bytes = input.receive(ctx, started).await?;
        let (mut lines, digest) = installation(&bytes, ctx, slot.alias(), IMPLEMENTATION)?;
        let source = pg_edge(
            &mut lines,
            ctx.address(),
            ctx.boot(),
            "from",
            KV_ALIAS,
            KV_IMPLEMENTATION,
            KV_NODE,
        )?;
        Ok(Self { source, digest })
    }

    /// 对账所需的本槽完整安装字节摘要。
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// 在解码、借池前核对原宿主给出的来源、Service 入口和两个摘要。
    /// # Errors
    /// 未匹配安装的精确边时拒绝，不查看消息体。
    pub fn authorize(&self, msg: &Incoming) -> Result<PgOperation, Status> {
        self.operation(msg.source(), msg.entry(), msg.wire())
    }

    fn operation(
        &self,
        source: ServiceAddress,
        entry: Entry,
        wire: WireContract,
    ) -> Result<PgOperation, Status> {
        if source != self.source || !matches!(entry, Entry::Service) {
            return Err(Status::DENIED);
        }
        if wire == PG_READ_OUT.wire {
            Ok(PgOperation::Read)
        } else if wire == PG_PUT_OUT.wire {
            Ok(PgOperation::Put)
        } else {
            Err(Status::DENIED)
        }
    }
}

fn pg_edge<'a>(
    lines: &mut impl Iterator<Item = &'a str>,
    own: ServiceAddress,
    own_boot: u64,
    tag: &str,
    alias: &str,
    implementation: &str,
    peer_node: u16,
) -> Result<ServiceAddress, Status> {
    // 远端 boot 来自本批实表的受权启动器；运行时只比较不会跨 boot 重用的精确地址。
    let local_boot = (own.node().get() == peer_node).then_some(own_boot);
    let (peer, tail) = row_at(lines, tag, alias, implementation, peer_node, local_boot)?;
    let contracts = format!(
        "{} {}",
        wire_fields("service", PG_READ_OUT.wire),
        wire_fields("service", PG_PUT_OUT.wire)
    );
    if peer == own || tail != Some(&contracts) || lines.next().is_some() {
        return Err(Status::DENIED);
    }
    Ok(peer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_edge_pins_same_batch_row_and_complete_contracts() {
        let address = |node, seq| ServiceAddress::try_from((u64::from(node) << 48) | seq).unwrap();
        let own = address(KV_NODE, 1);
        let peer = address(KV_NODE, 2);
        let put = wire_fields("service", PG_PUT_OUT.wire);
        let record = |boot, tail: &str| {
            format!(
                "from a-kv example.player {KV_NODE} {boot} {} {} {tail}",
                peer.bits(),
                wire_fields("service", PG_READ_OUT.wire)
            )
        };
        let parse = |s: &str| {
            pg_edge(
                &mut s.split('\n'),
                own,
                10,
                "from",
                KV_ALIAS,
                KV_IMPLEMENTATION,
                KV_NODE,
            )
        };
        assert_eq!(parse(&record(10, &put)), Ok(peer));
        assert_eq!(parse(&record(11, &put)), Err(Status::DENIED));
        assert_eq!(
            parse(&record(10, &format!("{put}\nextra"))),
            Err(Status::DENIED)
        );
        let mut wrong = PG_PUT_OUT.wire;
        wrong.response[0] ^= 1;
        assert_eq!(
            parse(&record(10, &wire_fields("service", wrong))),
            Err(Status::DENIED)
        );
    }

    #[test]
    fn pg_source_rejects_wrong_address_entry_and_wire_before_decode() {
        let a = |seq| ServiceAddress::try_from((u64::from(KV_NODE) << 48) | seq).unwrap();
        let source = PgSource {
            source: a(1),
            digest: String::new(),
        };
        let wire = PG_PUT_OUT.wire;
        assert_eq!(
            source.operation(a(1), Entry::Service, wire),
            Ok(PgOperation::Put)
        );
        assert_eq!(
            source.operation(a(2), Entry::Service, wire),
            Err(Status::DENIED)
        );
        assert_eq!(
            source.operation(
                a(1),
                Entry::Player {
                    push_session: Default::default()
                },
                wire
            ),
            Err(Status::DENIED)
        );
        let mut wrong = wire;
        wrong.request[0] ^= 1;
        assert_eq!(
            source.operation(a(1), Entry::Service, wrong),
            Err(Status::DENIED)
        );
    }
}
