//! I 槽裁过的一次性交接；收取复用原 V1 管道，不接受 M 映射或运行期更新。
use super::{ApiRoute, Call};
use ace_server_sdk::StartupInput;
use ace_server_sdk::{
    Context, Incoming, RpcMethod, ServiceAddress, Status,
    native::{Entry, Method, PeerAccess, WireContract},
};
use sha2::{Digest, Sha256};
use std::time::Instant;

/// 由部署清单选择的三个独立 API 原启动槽。
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ApiSlot {
    /// 应用只读。
    App,
    /// 第三方只读。
    Third,
    /// 管理写。
    Admin,
}

impl ApiSlot {
    /// 原启动槽名，不用于别名解析。
    pub const fn alias(self) -> &'static str {
        match self {
            Self::App => "a-app",
            Self::Third => "a-third",
            Self::Admin => "a-admin",
        }
    }
}

/// KV 入站通过精确边核验后允许执行的动作。
#[derive(Clone, Copy)]
pub enum KvOperation {
    /// 只读 Player 边。
    Read,
    /// 管理 Service 写边。
    Write,
}

/// 由服务装配从实际 KV descriptor 选定的两种方法；载荷不能自选方法或实现。
#[derive(Clone, Copy)]
pub struct KvContract {
    implementation: &'static str,
    read: Method,
    write: Method,
}

impl KvContract {
    /// 静态绑定本包唯一的 KV 实现及其 Read/Write 接收声明。
    pub const fn new(implementation: &'static str, read: Method, write: Method) -> Self {
        Self {
            implementation,
            read,
            write,
        }
    }

    /// 从本原槽的 V1 输入装一条出站边，只能取得此槽已绑定的方法和目标。
    /// # Errors
    /// 管道未完成、批次/自身/对端/契约不符，或 typed 发送声明不符时拒绝安装。
    pub async fn receive_route<Q, R>(
        self,
        slot: ApiSlot,
        ctx: Context,
        input: StartupInput,
        started: Instant,
        write: RpcMethod<Q, R>,
    ) -> Result<ApiRoute<Q, R>, Status> {
        self.check()?;
        let send = write.descriptor();
        if send.wire != self.write.wire || send.directions & 2 == 0 {
            return Err(Status::PROTOCOL);
        }
        let (entry, method, call) = match slot {
            ApiSlot::Admin => (
                "service",
                self.write,
                Call::Write(write, self.write.max_reply_bytes),
            ),
            _ => ("player-none", self.read, Call::Read(self.read)),
        };
        let bytes = input.receive(&ctx, started).await?;
        let (mut lines, digest) = installation(&bytes, &ctx, slot.alias(), "api")?;
        let target = edge(
            &ctx,
            &mut lines,
            "to",
            "a-kv",
            self.implementation,
            entry,
            method.wire,
        )?;
        if target == ctx.address() || lines.next().is_some() {
            return Err(Status::DENIED);
        }
        Ok(ApiRoute {
            ctx,
            #[cfg(feature = "http1")]
            slot,
            target,
            call,
            digest,
        })
    }

    /// 从 KV 原槽的 V1 输入装三条固定入站边，不收其它调用者、端点或方法。
    /// # Errors
    /// 管道、同批次的实表三元组、三个互异来源或任一契约不全即保持关闭。
    pub async fn receive_sources(
        self,
        ctx: &Context,
        input: StartupInput,
        started: Instant,
    ) -> Result<KvSources, Status> {
        self.check()?;
        let bytes = input.receive(ctx, started).await?;
        let (sources, mut lines) = self.parse_sources(ctx, &bytes)?;
        if lines.next().is_some() {
            return Err(Status::DENIED);
        }
        Ok(sources)
    }

    pub(super) fn parse_sources<'a>(
        self,
        ctx: &Context,
        bytes: &'a [u8],
    ) -> Result<(KvSources, std::str::Split<'a, char>), Status> {
        let (mut lines, digest) = installation(bytes, ctx, "a-kv", self.implementation)?;
        let app = edge(
            ctx,
            &mut lines,
            "from",
            "a-app",
            "api",
            "player-none",
            self.read.wire,
        )?;
        let third = edge(
            ctx,
            &mut lines,
            "from",
            "a-third",
            "api",
            "player-none",
            self.read.wire,
        )?;
        let admin = edge(
            ctx,
            &mut lines,
            "from",
            "a-admin",
            "api",
            "service",
            self.write.wire,
        )?;
        if [app, third, admin].contains(&ctx.address())
            || app == third
            || app == admin
            || third == admin
        {
            return Err(Status::DENIED);
        }
        Ok((
            KvSources {
                read: ([app, third], self.read.wire),
                write: (admin, self.write.wire),
                digest,
            },
            lines,
        ))
    }

    pub(super) fn check(self) -> Result<(), Status> {
        if self.read.client_callable != 1
            || self.write.client_callable != 0
            || self.read.wire.key == self.write.wire.key
            || [self.read, self.write].iter().any(|m| {
                m.directions & 1 == 0
                    || m.peer_control != PeerAccess::None
                    || m.wire.key == 0
                    || m.wire.response == [0; 32]
                    || m.max_reply_bytes == 0
            })
        {
            return Err(Status::PROTOCOL);
        }
        Ok(())
    }
}

/// 本代 KV 的只读来源表；不从消息、别名或角色名续授。
pub struct KvSources {
    read: ([ServiceAddress; 2], WireContract),
    write: (ServiceAddress, WireContract),
    digest: String,
}

impl KvSources {
    #[cfg(feature = "pgsql")]
    pub(super) fn has_source(&self, addr: ServiceAddress) -> bool {
        self.read.0.contains(&addr) || self.write.0 == addr
    }

    /// 本槽实际安装的完整交接字节的 SHA-256。
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// 在解码和触碰业务状态前核宿主交付的完整信封。
    /// # Errors
    /// 未匹配任何精确来源/入口/方法边时返回 Denied。
    pub fn authorize(&self, msg: &Incoming) -> Result<KvOperation, Status> {
        match msg.entry() {
            Entry::Player { push_session }
                if push_session.is_none()
                    && self.read.0.contains(&msg.source())
                    && self.read.1 == msg.wire() =>
            {
                Ok(KvOperation::Read)
            }
            Entry::Service if self.write == (msg.source(), msg.wire()) => Ok(KvOperation::Write),
            _ => Err(Status::DENIED),
        }
    }
}

pub(super) fn installation<'a>(
    bytes: &'a [u8],
    ctx: &Context,
    alias: &str,
    implementation: &str,
) -> Result<(std::str::Split<'a, char>, String), Status> {
    let text = std::str::from_utf8(bytes).map_err(|_| Status::PROTOCOL)?;
    let mut lines = text.strip_suffix('\n').ok_or(Status::PROTOCOL)?.split('\n');
    let header = format!(
        "ACE-API-ENTRY/1 {} {} {}",
        std::process::id(),
        ctx.address().node(),
        ctx.boot()
    );
    if lines.next() != Some(&header) || !(1..=ServiceAddress::MAX_SEQUENCE).contains(&ctx.boot()) {
        return Err(Status::DENIED);
    }
    let (address, tail) = row(ctx, &mut lines, "self", alias, implementation)?;
    if address != ctx.address() || tail.is_some() {
        return Err(Status::DENIED);
    }
    Ok((lines, format!("{:x}", Sha256::digest(bytes))))
}

fn row<'a>(
    ctx: &Context,
    lines: &mut impl Iterator<Item = &'a str>,
    tag: &str,
    alias: &str,
    implementation: &str,
) -> Result<(ServiceAddress, Option<&'a str>), Status> {
    row_at(
        lines,
        tag,
        alias,
        implementation,
        ctx.address().node().get(),
        Some(ctx.boot()),
    )
}

pub(super) fn row_at<'a>(
    lines: &mut impl Iterator<Item = &'a str>,
    tag: &str,
    alias: &str,
    implementation: &str,
    node: u16,
    local_boot: Option<u64>,
) -> Result<(ServiceAddress, Option<&'a str>), Status> {
    let prefix = format!("{tag} {alias} {implementation} {node} ");
    let rest = lines
        .next()
        .and_then(|s| s.strip_prefix(&prefix))
        .ok_or(Status::DENIED)?;
    let (boot, rest) = rest.split_once(' ').ok_or(Status::DENIED)?;
    let boot_value = boot.parse::<u64>().map_err(|_| Status::DENIED)?;
    if boot_value.to_string() != boot
        || !(1..=ServiceAddress::MAX_SEQUENCE).contains(&boot_value)
        || local_boot.is_some_and(|expected| expected != boot_value)
    {
        return Err(Status::DENIED);
    }
    let (bits, tail) = rest
        .split_once(' ')
        .map_or((rest, None), |(n, s)| (n, Some(s)));
    let address = bits
        .parse::<u64>()
        .ok()
        .and_then(|n| ServiceAddress::try_from(n).ok())
        .ok_or(Status::PROTOCOL)?;
    if address.node().get() != node {
        return Err(Status::DENIED);
    }
    Ok((address, tail))
}

fn edge<'a>(
    ctx: &Context,
    lines: &mut impl Iterator<Item = &'a str>,
    tag: &str,
    alias: &str,
    implementation: &str,
    entry: &str,
    wire: WireContract,
) -> Result<ServiceAddress, Status> {
    let (address, tail) = row(ctx, lines, tag, alias, implementation)?;
    if tail != Some(&wire_fields(entry, wire)) {
        return Err(Status::DENIED);
    }
    Ok(address)
}

pub(super) fn wire_fields(entry: &str, wire: WireContract) -> String {
    let hex = |digest: [u8; 32]| {
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let [id, revision, options] = wire.codec;
    format!(
        "{entry} {} {id} {revision} {options} {} {}",
        wire.key,
        hex(wire.request),
        hex(wire.response)
    )
}
