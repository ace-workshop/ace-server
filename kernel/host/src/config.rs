//! 清单装配与运行时预算。读取清单不创建实例、身份目录或监听器。业务配置对宿主始终是不透明文本。
use crate::loader::{Implementations, LoadError, valid_name};
use ace_server_abi::{
    Status,
    native::{BootstrapEntry, Entry as MessageEntry, HostOp, SdkLimits},
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    env::consts::{DLL_PREFIX, DLL_SUFFIX},
    ffi::OsString,
    fmt,
    fs::File,
    io::{self, Read},
    net::{IpAddr, SocketAddr},
    num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
};

const MAX_PRIVATE: usize = 64 * 1024;
const MAX_MANIFEST: u64 = 1024 * 1024;
/// 静态装配失败；不通过此错误掩盖运行时尚不可用。
#[derive(Debug)]
pub enum ConfigError {
    /// 读取源文件失败。
    Io(io::Error),
    /// TOML 结构不合法。
    Toml(Box<toml::de::Error>),
    /// 部署配置的静态约束不满足。
    Invalid(&'static str),
    /// 加载的实际实现不满足清单。
    Library(LoadError),
}
impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "读取清单：{e}"),
            Self::Toml(e) => write!(f, "解析清单：{e}"),
            Self::Invalid(s) => write!(f, "清单无效：{s}"),
            Self::Library(e) => write!(f, "校验启动库：{e}"),
        }
    }
}
impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Toml(e) => Some(e.as_ref()),
            Self::Library(e) => Some(e),
            Self::Invalid(_) => None,
        }
    }
}
/// 调度与入站资源的有限设置，分开描述条数、字节、任务与 poll 次数。
#[derive(Clone, Copy, Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Budgets {
    /// 每实例业务队列条数。
    pub mailbox_entries: NonZeroUsize,
    /// 每实例负载预算字节。
    pub payload_bytes: NonZeroU64,
    /// 同时驻留的业务任务上限。
    pub task_slots: NonZeroU32,
    /// 整个宿主唯一的多线程 runtime 的工作线程数。
    #[serde(default = "default_workers")]
    pub workers: NonZeroUsize,
    /// 包含初始化、待认领及停止中实例的全局上限。
    #[serde(default = "default_instances")]
    pub instances: NonZeroUsize,
    /// 每类独立预留的槽数（每实例 pending、timer、订阅、管理结果）。
    #[serde(default = "default_slots")]
    pub control_slots: NonZeroUsize,
    /// 最大 RPC/timer 相对期限；初始化和未认领 ticket 也受此限约束。
    #[serde(default = "default_timeout")]
    pub timeout_ms: NonZeroU64,
    /// 全节点监听槽数，包括未交付的异步监听结果。
    #[serde(default = "default_listeners")]
    pub net_listeners: NonZeroUsize,
    /// 全节点连接槽数；Closed 至 owner 显式归还期间仍占槽。
    #[serde(default = "default_slots")]
    pub net_connections: NonZeroUsize,
    /// 独立于 RPC 的整节点网络负载预算（读、事件、出口及 KCP 核心）。
    #[serde(default = "default_net_bytes")]
    pub net_buffer_bytes: NonZeroUsize,
    /// 含应用头的单帧上限；KCP 还受 127 片限制。
    #[serde(default = "default_frame")]
    pub net_frame_bytes: NonZeroUsize,
    /// 无合法 KCP 入站的超时毫秒；公共 Hello 和待确认候选另有更短期限。
    #[serde(default = "default_net_idle")]
    pub net_idle_ms: NonZeroU32,
    /// 一个执行轮次最多的用户 Future poll 数。
    pub polls_per_turn: NonZeroU32,
}
fn default_listeners() -> NonZeroUsize {
    NonZeroUsize::new(16).unwrap()
}
fn default_net_bytes() -> NonZeroUsize {
    NonZeroUsize::new(64 << 20).unwrap()
}
fn default_frame() -> NonZeroUsize {
    NonZeroUsize::new(ace_transport::MAX_FRAME).unwrap()
}
fn default_net_idle() -> NonZeroU32 {
    NonZeroU32::new(30_000).unwrap()
}
fn default_workers() -> NonZeroUsize {
    NonZeroUsize::new(2).unwrap()
}
fn default_instances() -> NonZeroUsize {
    NonZeroUsize::new(128).unwrap()
}
fn default_slots() -> NonZeroUsize {
    NonZeroUsize::new(64).unwrap()
}
fn default_timeout() -> NonZeroU64 {
    NonZeroU64::new(30_000).unwrap()
}
impl Budgets {
    /// 交给插件的那部分预算，不把宿主队列槽或 poll 预算解释为 SDK 任务数。
    pub fn sdk_limits(&self) -> SdkLimits {
        SdkLimits {
            task_slots: self.task_slots,
            stream_tasks: 0,
            payload_bytes: self.payload_bytes,
        }
    }
}
/// 清单对具体实例授予的特殊入口能力，默认均禁用。实现声明本身不是授权。
#[derive(Default, Deserialize, Debug, Clone, Copy)]
#[serde(default, deny_unknown_fields)]
pub struct IngressGrants {
    /// 可代外部玩家转发原始字节。
    pub player_entry: bool,
    /// 可操作所属节点控制资源。
    pub peer_control: bool,
}
impl IngressGrants {
    /// 从已绑定调用实例的授权核对原语。不授予对任意资源、方法、管理或路由的权限。
    ///
    /// # Errors
    /// 普通实例尝试发送玩家入口标志或行使节点控制能力时返回 Denied。
    pub fn check(&self, op: &HostOp<'_>) -> Result<(), Status> {
        match op {
            HostOp::Send(out) | HostOp::Request(out)
                if matches!(out.entry, MessageEntry::Player { .. }) && !self.player_entry =>
            {
                Err(Status::DENIED)
            }
            HostOp::PeerListen(_)
            | HostOp::PeerConnect(..)
            | HostOp::PeerSendControl(..)
            | HostOp::PeerAdmit(..)
            | HostOp::PeerClose(_)
                if !self.peer_control =>
            {
                Err(Status::DENIED)
            }
            _ => Ok(()),
        }
    }
}
/// 原启动槽选定的端点；库只见槽号，不向宿主传地址。
#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum StreamDirection {
    Listen,
    Dial,
}
#[derive(Deserialize, Debug, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct StreamEndpoint {
    pub slot: NonZeroU16,
    pub direction: StreamDirection,
    pub address: SocketAddr,
    pub connections: NonZeroU16,
}
#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct ServiceConfig {
    pub(crate) implementation: Option<String>,
    pub(crate) alias: Option<String>,
    #[serde(default)]
    pub(crate) grants: IngressGrants,
    #[serde(default)]
    pub(crate) streams: Vec<StreamEndpoint>,
    #[serde(default)]
    pub(crate) guard_create_reply: bool,
    #[serde(flatten)]
    pub(crate) private: toml::Table,
}
impl ServiceConfig {
    pub(crate) fn protected(&self) -> bool {
        self.grants.player_entry
            || self.grants.peer_control
            || self.guard_create_reply
            || !self.streams.is_empty()
    }
    pub(crate) fn config_bytes(&self) -> Result<Vec<u8>, Status> {
        let c = toml::to_string(&self.private).map_err(|_| Status::PROTOCOL)?;
        if c.len() > MAX_PRIVATE {
            return Err(Status::TOO_SMALL);
        }
        Ok(c.into_bytes())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    Create,
    Prepare,
    Start,
}

/// 受管节点传输的部署边界。规则是授权域，不是活跃成员目录。
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerDeployment {
    pub advertised: SocketAddr,
    pub allow: Vec<PeerRule>,
}
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct PeerRule {
    ip: IpAddr,
    nodes: [u16; 2],
    ports: [u16; 2],
}
impl PeerDeployment {
    pub(crate) fn permits(&self, node: u16, addr: SocketAddr, outbound: bool) -> bool {
        self.allow.iter().any(|r| {
            r.ip == addr.ip()
                && (r.nodes[0]..=r.nodes[1]).contains(&node)
                && (!outbound || (r.ports[0]..=r.ports[1]).contains(&addr.port()))
        })
    }
}
// 不解析角色：显式 first 和 last 之间收回其余清单实例及运行中创建的实例。
#[derive(Deserialize, Debug, Clone)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ShutdownConfig {
    first: Vec<String>,
    last: Vec<String>,
    pub(crate) stdin_stop: bool,
    pub(crate) cancel_after_ms: u64,
    pub(crate) timeout_ms: u64,
}
impl Default for ShutdownConfig {
    fn default() -> Self {
        Self {
            first: vec![],
            last: vec![],
            stdin_stop: true,
            cancel_after_ms: 4_000,
            timeout_ms: 5_000,
        }
    }
}
impl ShutdownConfig {
    pub(crate) fn aliases(&self) -> impl Iterator<Item = &str> {
        self.first.iter().chain(&self.last).map(String::as_str)
    }
    pub(crate) fn rank(&self, alias: &str) -> isize {
        if let Some(i) = self.first.iter().position(|a| a == alias) {
            i as isize - self.first.len() as isize
        } else {
            self.last
                .iter()
                .position(|a| a == alias)
                .map_or(0, |i| i as isize + 1)
        }
    }
}
/// 实现发现、一次性入口选择、部署边界和按名读取的服务私有配置。
#[derive(Deserialize, Debug)]
pub struct Manifest {
    revision: u32,
    /// 部署指定的非零节点号。
    pub node: NonZeroU16,
    /// 每次预留的流水号数量。
    pub sequence_block: NonZeroU64,
    /// 实际运行时使用的有限预算；只读检查不消耗槽位。
    pub budgets: Budgets,
    pub(crate) peers: Option<PeerDeployment>,
    #[serde(default)]
    pub(crate) shutdown: ShutdownConfig,
    libraries: Vec<String>,
    bootstrap: String,
    #[serde(flatten)]
    pub(crate) services: BTreeMap<String, ServiceConfig>,
}
impl Manifest {
    /// 读取并校验有限清单，不加载库或写盘。
    ///
    /// # Errors
    /// 文件过大、非法字段、无效库名、保护配置或预算均拒绝。
    pub fn read(path: &Path) -> Result<Self, ConfigError> {
        let mut raw = Vec::new();
        File::open(path)
            .map_err(ConfigError::Io)?
            .take(MAX_MANIFEST + 1)
            .read_to_end(&mut raw)
            .map_err(ConfigError::Io)?;
        if raw.len() as u64 > MAX_MANIFEST {
            return Err(ConfigError::Invalid("配置超过读取上限"));
        }
        let s = std::str::from_utf8(&raw).map_err(|_| ConfigError::Invalid("不是 UTF-8"))?;
        let m: Self = toml::from_str(s).map_err(|e| ConfigError::Toml(Box::new(e)))?;
        m.validate()?;
        Ok(m)
    }
    pub(crate) fn validate(&self) -> Result<(), ConfigError> {
        let b = &self.budgets;
        if let Some(p) = &self.peers
            && (p.allow.len() > 256
                || !p.permits(self.node.get(), p.advertised, true)
                || p.allow.iter().any(|r| {
                    r.ip.is_unspecified()
                        || r.ip.is_multicast()
                        || r.nodes[0] == 0
                        || r.nodes[0] > r.nodes[1]
                        || r.ports[0] == 0
                        || r.ports[0] > r.ports[1]
                })
                || b.net_frame_bytes.get() < 140)
        {
            return Err(ConfigError::Invalid("节点授权域、通告端点或节点帧上限无效"));
        }
        if b.net_listeners.get() > 256
            || b.net_connections.get() > 4096
            || b.net_buffer_bytes.get() > 1 << 30
            || !(116..=4 << 20).contains(&b.net_frame_bytes.get())
            || b.net_idle_ms.get() > ace_transport::MAX_AGE_MS
            || b.workers.get() > 256
            || b.instances.get() > 4096
            || b.mailbox_entries.get() > 65536
            || b.task_slots.get() > 65536
            || b.control_slots.get() > 65536
            || b.payload_bytes.get() > 1 << 30
            || b.polls_per_turn.get() > 4096
            || b.timeout_ms.get() > 86_400_000
            || b.instances.get() * b.mailbox_entries.get() > 1 << 20
            || b.instances.get() * b.control_slots.get() > 1 << 20
            || b.instances.get() as u64 * b.payload_bytes.get() > 1 << 31
        {
            return Err(ConfigError::Invalid("运行时预算超过有限支持域"));
        }
        if self.revision != 1
            || self.libraries.is_empty()
            || self.libraries.len() > 128
            || !self.libraries.contains(&self.bootstrap)
        {
            return Err(ConfigError::Invalid("版本、入口或库数量不符"));
        }
        let mut libs = BTreeSet::new();
        for f in &self.libraries {
            if f.is_empty()
                || f.len() > 128
                || !f
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                || !libs.insert(f)
            {
                return Err(ConfigError::Invalid("库名重复或不是文件基名"));
            }
        }
        if self
            .services
            .values()
            .filter(|e| e.grants.peer_control)
            .count()
            > 1
        {
            return Err(ConfigError::Invalid("同一节点不能授权两个节点控制实例"));
        }
        for (name, e) in &self.services {
            if !valid_name(name)
                || e.alias.as_deref().is_some_and(|a| !valid_alias(a))
                || e.implementation.as_deref().is_some_and(|k| !valid_name(k))
                || e.config_bytes().is_err()
            {
                return Err(ConfigError::Invalid("服务名、别名、实现或私有配置无效"));
            }
        }
        // 每端点有独立、不可互借的额度，从节点原总账切出；默认清单不切分。
        let mut listeners = 0;
        let mut connections = 0;
        for e in self.services.values() {
            let mut slots = BTreeSet::new();
            let mut owner_connections = 0;
            let mut owner_listeners = 0;
            for endpoint in &e.streams {
                let ip = endpoint.address.ip().to_canonical();
                if !slots.insert(endpoint.slot)
                    || ip.is_unspecified()
                    || ip.is_multicast()
                    || (endpoint.direction == StreamDirection::Dial && endpoint.address.port() == 0)
                {
                    return Err(ConfigError::Invalid("流端点重复或不是明确的数值端点"));
                }
                owner_connections += usize::from(endpoint.connections.get());
                owner_listeners += usize::from(endpoint.direction == StreamDirection::Listen);
                if owner_connections >= b.task_slots.get() as usize
                    || owner_connections + owner_listeners > b.control_slots.get()
                {
                    return Err(ConfigError::Invalid("流的驱动/就绪预留超出本实例预算"));
                }
            }
            connections += owner_connections;
            listeners += owner_listeners;
        }
        // 为原 TCP/KCP 各留一槽，配置节点传输再留一槽；不把 player_entry 当成 Gate 角色。
        let legacy = 2 + usize::from(self.peers.is_some());
        if connections != 0
            && (connections + legacy > b.net_connections.get()
                || listeners + legacy > b.net_listeners.get())
        {
            return Err(ConfigError::Invalid("流端点不能占用原传输所需节点余量"));
        }
        let stop = &self.shutdown;
        let mut aliases = BTreeSet::new();
        if stop.cancel_after_ms == 0
            || stop.cancel_after_ms >= stop.timeout_ms
            || stop.timeout_ms > 60_000
            || stop
                .aliases()
                .any(|name| !valid_alias(name) || !aliases.insert(name))
        {
            return Err(ConfigError::Invalid("关闭别名重复或全局期限无效"));
        }
        Ok(())
    }
    /// 查询配置名的原槽保护声明；声明不等于建立了实际授权。
    pub fn ingress_grants(&self, name: &str) -> Option<IngressGrants> {
        self.services.get(name).map(|e| e.grants)
    }
    /// 返回本次配置选择的、按文件基名定位的引导库。
    pub fn bootstrap_library(&self) -> &str {
        &self.bootstrap
    }
    /// 将基名映射为所选目录中当前平台的真实动态库文件名。
    pub fn library_paths(&self, dir: &Path) -> Vec<PathBuf> {
        self.libraries
            .iter()
            .map(|n| dir.join(format!("{DLL_PREFIX}{n}{DLL_SUFFIX}")))
            .collect()
    }
    /// 核对实际已装载入口与显式配置的服务实现，不运行引导。
    ///
    /// # Errors
    /// 选中库缺少同映像启动入口，或服务表选择的实现未装载时失败。
    pub fn check(&self, registry: &Implementations) -> Result<(), ConfigError> {
        self.entry(registry)?;
        if self.services.iter().any(|(name, e)| {
            registry
                .descriptor(e.implementation.as_deref().unwrap_or(name))
                .is_none()
        }) {
            return Err(ConfigError::Invalid("选定服务的实现未装载"));
        }
        Ok(())
    }
    pub(crate) fn entry(
        &self,
        registry: &Implementations,
    ) -> Result<&'static BootstrapEntry, ConfigError> {
        let file = OsString::from(format!("{DLL_PREFIX}{}{DLL_SUFFIX}", self.bootstrap));
        registry
            .bootstrap(&file)
            .ok_or(ConfigError::Invalid("选定库未提供启动入口"))
    }
}

fn valid_alias(name: &str) -> bool {
    !name.is_empty() && name.len() <= 128
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manifest_rejects_excessive_aggregate_allocation() {
        let mut m: Manifest =
            toml::from_str(include_str!("../../../tests/fixtures/runtime.toml")).unwrap();
        m.budgets.instances = NonZeroUsize::new(4096).unwrap();
        m.budgets.mailbox_entries = NonZeroUsize::new(65536).unwrap();
        assert!(m.validate().is_err());
    }
    #[test]
    fn streams_reserve_distinct_owner_partitions_and_leave_legacy_room() {
        let mut m: Manifest =
            toml::from_str(include_str!("../../../tests/fixtures/runtime.toml")).unwrap();
        let endpoint: StreamEndpoint =
            toml::from_str("slot=1\ndirection='listen'\naddress='127.0.0.1:0'\nconnections=1")
                .unwrap();
        // 两个原槽可以是同实现、同逻辑槽号，但各有独立的一次 bind 与连接额度。
        m.services.get_mut("echo").unwrap().streams.push(endpoint);
        m.services
            .get_mut("handoff")
            .unwrap()
            .streams
            .push(endpoint);
        m.validate().unwrap();
        // 只验静态清单：同一个 IPv4 地址两种数值表示不能改变端点规则。
        use StreamDirection::{Dial, Listen};
        use std::net::Ipv4Addr;
        for (ip, direction, port, allowed) in [
            (Ipv4Addr::LOCALHOST, Listen, 0, true),
            (Ipv4Addr::UNSPECIFIED, Listen, 0, false),
            (Ipv4Addr::new(224, 0, 0, 1), Dial, 1, false),
            (Ipv4Addr::LOCALHOST, Dial, 0, false),
            (Ipv4Addr::LOCALHOST, Dial, 1, true),
        ] {
            for addr in [IpAddr::V4(ip), IpAddr::V6(ip.to_ipv6_mapped())] {
                m.services.get_mut("echo").unwrap().streams[0] = StreamEndpoint {
                    address: SocketAddr::new(addr, port),
                    direction,
                    ..endpoint
                };
                assert_eq!(m.validate().is_ok(), allowed, "{direction:?} {addr}:{port}");
            }
        }
        m.services.get_mut("echo").unwrap().streams[0] = endpoint;
        m.services.get_mut("echo").unwrap().streams.push(endpoint);
        assert!(m.validate().is_err());
        m.services.get_mut("echo").unwrap().streams.pop();
        m.budgets.net_connections = 2.try_into().unwrap();
        assert!(m.validate().is_err());
    }
    #[test]
    fn shutdown_requires_distinct_aliases_and_one_bounded_deadline() {
        let mut m: Manifest = toml::from_str(include_str!("../../../config/server.toml")).unwrap();
        m.shutdown.last.push(m.shutdown.first[0].clone());
        assert!(m.validate().is_err());
        m.shutdown.last.pop();
        m.shutdown.cancel_after_ms = m.shutdown.timeout_ms;
        assert!(m.validate().is_err());
    }
    #[test]
    fn peer_rule_checks_observed_ip_node_range_and_advertised_port() {
        let cfg: PeerDeployment = toml::from_str(
            r#"advertised="127.0.0.1:4001"
allow=[{ip="127.0.0.1",nodes=[1,4],ports=[4001,4004]}]"#,
        )
        .unwrap();
        let observed = "127.0.0.1:50123".parse().unwrap();
        assert!(cfg.permits(2, observed, false));
        assert!(!cfg.permits(2, observed, true));
        assert!(!cfg.permits(2, "127.0.0.2:4002".parse().unwrap(), false));
        assert!(!cfg.permits(5, observed, false));
        assert!(cfg.permits(2, "127.0.0.1:4002".parse().unwrap(), true));
    }
}
