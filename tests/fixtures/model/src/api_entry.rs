//! 本机 I 夹具的唯一键与样例发信序列，不是 API 角色协议或认证替身。
use ace_api::{ApiRoute, ApiSlot, KvContract};
use ace_codec::{AceCodec, Codec, Schema, TypedMethod};
use ace_server_sdk::StartupInput;
use ace_server_sdk::{
    ActorService, Context, Direction, Handler, Incoming, RpcMethod, ServiceAddress, State, Status,
    TypedRpcError, native::*,
};
#[cfg(feature = "mac-mtls")]
use std::num::{NonZeroU16, NonZeroU64};
use std::{
    os::fd::BorrowedFd,
    time::{Duration, Instant},
};

/// 夹具唯一中性键。
pub const KEY: &str = "p2-int-1";
const CEILING: u32 = 1024;

/// 只读请求。
#[derive(ace_serialize_derive::AceSerialize)]
pub struct ReadKey {
    /// 中性键，不携带权限或选路数据。
    #[ace(order = 0)]
    pub key: String,
}
/// 管理写请求。
#[derive(ace_serialize_derive::AceSerialize)]
pub struct WriteKey {
    /// 与 ReadKey 相同的中性键。
    #[ace(order = 0)]
    pub key: String,
    /// 写入的合成整数。
    #[ace(order = 1)]
    pub value: i32,
}
/// 同一个键的权威值和版本；每次有效写增加一次版本。
#[derive(Clone, Copy, Default, ace_serialize_derive::AceSerialize)]
pub struct KeyValue {
    /// 当前值。
    #[ace(order = 0)]
    pub value: i32,
    /// 当前版本。
    #[ace(order = 1)]
    pub version: u64,
}
impl Schema for ReadKey {
    const CANONICAL: &'static str = "fixture.ReadKey/1{0:key:!utf8(p2-int-1)}";
    const DIGEST: [u8; 32] = [
        0x97, 0x05, 0x67, 0x66, 0x02, 0x4f, 0x8e, 0x07, 0xc2, 0xd5, 0x63, 0xfc, 0xbb, 0xc2, 0xab,
        0x28, 0x13, 0x9d, 0xc5, 0x61, 0x61, 0xf3, 0xf0, 0x2f, 0xfa, 0x3d, 0x3a, 0xe7, 0x30, 0xef,
        0xb0, 0x80,
    ];
}
impl Schema for WriteKey {
    const CANONICAL: &'static str = "fixture.WriteKey/1{0:key:!utf8(p2-int-1);1:value:!i32}";
    const DIGEST: [u8; 32] = [
        0xe7, 0xde, 0xca, 0xa6, 0x7d, 0xb9, 0xeb, 0x57, 0xa4, 0x29, 0x34, 0x6e, 0x93, 0xd7, 0x21,
        0x66, 0xb2, 0x09, 0x3d, 0xe4, 0x9d, 0x8f, 0x55, 0x76, 0xad, 0x21, 0x1b, 0x21, 0xd8, 0xa3,
        0xc7, 0xb6,
    ];
}
impl Schema for KeyValue {
    const CANONICAL: &'static str = "fixture.KeyValue/1{0:value:!i32;1:version:!u64}";
    const DIGEST: [u8; 32] = [
        0xe7, 0x73, 0x4d, 0x9f, 0x53, 0x8a, 0xa7, 0x5e, 0x71, 0x5e, 0x4c, 0xd0, 0x50, 0xb3, 0x44,
        0x82, 0x7c, 0xc9, 0x86, 0xd5, 0xc2, 0xc3, 0xd9, 0xad, 0x49, 0x0f, 0xf3, 0x60, 0xda, 0x10,
        0x2b, 0x9c,
    ];
}
#[cfg(test)]
#[test]
fn keyed_int_wire_digests_match_canonical() {
    use sha2::{Digest, Sha256};
    fn check<T: Schema>() {
        assert_eq!(Sha256::digest(T::CANONICAL.as_bytes())[..], T::DIGEST);
    }
    check::<ReadKey>();
    check::<WriteKey>();
    check::<KeyValue>();
}

const READ: TypedMethod<AceCodec, ReadKey, KeyValue> = TypedMethod::call(0x641, CEILING);
const WRITE: TypedMethod<AceCodec, WriteKey, KeyValue> = TypedMethod::call(0x642, CEILING);
const SEND_READ: RpcMethod<ReadKey, KeyValue> = RpcMethod::call(READ, Direction::Send);
const SEND_WRITE: RpcMethod<WriteKey, KeyValue> = RpcMethod::call(WRITE, Direction::Send);
/// KV 只读 handler 的 typed 输入/响应，只有安装的只读来源可达。
pub const READ_INPUT: RpcMethod<ReadKey, KeyValue> = RpcMethod::call(READ, Direction::Receive);
/// KV 管理 handler 的 typed 输入/响应，只有安装的管理来源可达。
pub const WRITE_INPUT: RpcMethod<WriteKey, KeyValue> = RpcMethod::call(WRITE, Direction::Receive);
/// 夹具仅 ReadKey 允许在宿主玩家入口接纳。
pub const READ_METHOD: Method = Method {
    client_callable: 1,
    ..READ_INPUT.descriptor()
};
/// 夹具双方沿同一组实际声明核对交接的完整 wire 契约。
pub const CONTRACT: KvContract =
    KvContract::new("example.player", READ_METHOD, WRITE_INPUT.descriptor());

/// 只供 HTTP/1 本机试件转换：沿用原 DTO、codec 及唯一键，不给发行格式或监听权。
#[cfg(feature = "http1")]
pub struct KeyedIntHttp;

#[cfg(feature = "http1")]
impl ace_api::http1::Http1Kv for KeyedIntHttp {
    type WriteKey = WriteKey;
    type Value = KeyValue;

    fn encode_read(ctx: &Context, dst: &mut [u8]) -> Result<usize, TypedRpcError> {
        let key = ReadKey { key: KEY.into() };
        Ok(READ
            .encode_input(&key, dst, &mut [0; 2048], ctx.limits_codec())?
            .len())
    }

    fn decode_read(ctx: &Context, bytes: &[u8]) -> Result<KeyValue, TypedRpcError> {
        Ok(AceCodec::decode(bytes, ctx.limits_codec())?)
    }

    fn decode_put(bytes: &[u8]) -> Option<WriteKey> {
        Some(WriteKey {
            key: KEY.into(),
            value: i32::from_le_bytes(bytes.try_into().ok()?),
        })
    }

    fn encode_reply(row: &KeyValue, dst: &mut [u8]) -> Result<usize, TypedRpcError> {
        let (value, version) = dst.get_mut(..12).ok_or(Status::TOO_SMALL)?.split_at_mut(4);
        value.copy_from_slice(&row.value.to_le_bytes());
        version.copy_from_slice(&row.version.to_le_bytes());
        Ok(12)
    }
}

/// 仅原 V1 构造可选的 API 夹具；默认仍是离线发信，没有业务入站控制。
pub struct ApiEntrySource {
    ctx: Context,
    slot: ApiSlot,
    input: Option<StartupInput>,
    started: Option<Instant>,
    #[cfg(feature = "mac-mtls")]
    mac: Option<MacMtlsConfig>,
}

#[cfg(feature = "mac-mtls")]
struct MacMtlsConfig {
    listen_slot: NonZeroU16,
    limit_ms: NonZeroU64,
}

#[cfg(feature = "mac-mtls")]
impl MacMtlsConfig {
    fn parse(config: &[u8]) -> Result<(String, Option<Self>), Status> {
        let mut fields: toml::Table =
            toml::from_str(std::str::from_utf8(config).map_err(|_| Status::PROTOCOL)?)
                .map_err(|_| Status::PROTOCOL)?;
        let mac = match fields.remove("mac_mtls") {
            None => None,
            Some(toml::Value::Table(mut table)) => {
                let mut integer = |key| {
                    table
                        .remove(key)
                        .and_then(|v| v.as_integer())
                        .ok_or(Status::PROTOCOL)
                };
                let listen_slot = u16::try_from(integer("listen_slot")?)
                    .ok()
                    .and_then(NonZeroU16::new)
                    .ok_or(Status::PROTOCOL)?;
                let limit_ms = u64::try_from(integer("limit_ms")?)
                    .ok()
                    .and_then(NonZeroU64::new)
                    .ok_or(Status::PROTOCOL)?;
                if !table.is_empty() {
                    return Err(Status::PROTOCOL);
                }
                Some(Self {
                    listen_slot,
                    limit_ms,
                })
            }
            _ => return Err(Status::PROTOCOL),
        };
        match fields.remove("mode") {
            Some(toml::Value::String(mode)) if fields.is_empty() => Ok((mode, mac)),
            _ => Err(Status::PROTOCOL),
        }
    }
}

#[cfg(all(test, feature = "mac-mtls"))]
#[test]
fn mac_mtls_config_preserves_old_mode_and_rejects_bad_endpoint_selection() {
    let parse = |text: &str| MacMtlsConfig::parse(text.as_bytes());
    let (mode, mac) = parse("mode = 'a-app'").unwrap();
    assert_eq!(mode, "a-app");
    assert!(mac.is_none());
    let (_, mac) =
        parse("mode = 'a-admin'\nmac_mtls = { listen_slot = 3, limit_ms = 1000 }").unwrap();
    let mac = mac.unwrap();
    assert_eq!((mac.listen_slot.get(), mac.limit_ms.get()), (3, 1000));
    for table in [
        "listen_slot = 0, limit_ms = 1000",
        "listen_slot = 3, limit_ms = 0",
        "listen_slot = 3, limit_ms = 1000, external = true",
    ] {
        assert!(matches!(
            parse(&format!("mode = 'a-app'\nmac_mtls = {{ {table} }}")),
            Err(Status::PROTOCOL)
        ));
    }
}

#[cfg(feature = "mac-mtls")]
const MAC_API_BUILD: &str = if cfg!(feature = "mac-mtls-replacement") {
    "replacement"
} else {
    "base"
};

fn log(ctx: &Context, text: &str) {
    ctx.command(HostOp::Log(0, text.into()));
}

impl ActorService for ApiEntrySource {
    const DESCRIPTOR: Descriptor = Descriptor::new(
        "api",
        env!("CARGO_PKG_VERSION"),
        &[SEND_READ.descriptor(), SEND_WRITE.descriptor()],
    );

    fn create(_: Context, _: &[u8]) -> Result<Self, Status> {
        Err(Status::DENIED)
    }

    fn create_with_startup_input(
        ctx: Context,
        config: &[u8],
        fd: BorrowedFd<'_>,
    ) -> Result<Self, Status> {
        #[cfg(feature = "mac-mtls")]
        let (mode, mac) = MacMtlsConfig::parse(config)?;
        #[cfg(not(feature = "mac-mtls"))]
        let mode = crate::runtime::mode(config)?;
        let slot = match mode.as_str() {
            "a-app" => ApiSlot::App,
            "a-third" => ApiSlot::Third,
            "a-admin" => ApiSlot::Admin,
            _ => return Err(Status::DENIED),
        };
        Ok(Self {
            ctx,
            slot,
            input: Some(StartupInput::copy_from(fd)?),
            started: None,
            #[cfg(feature = "mac-mtls")]
            mac,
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
        let (ctx, slot, input, started) =
            state.with(|s| Some((s.ctx.clone(), s.slot, s.input.take()?, s.started?)))?;
        #[cfg(feature = "mac-mtls")]
        let mac = state.with(|s| s.mac.take());
        Some(Box::pin(async move {
            match CONTRACT
                .receive_route(slot, ctx.clone(), input, started, SEND_WRITE)
                .await
            {
                Ok(route) => {
                    log(
                        &ctx,
                        &format!(
                            "api-entry installed slot={} boot={} target={} digest={}",
                            slot.alias(),
                            ctx.boot(),
                            route.target().bits(),
                            route.digest()
                        ),
                    );
                    #[cfg(feature = "mac-mtls")]
                    if let Some(mac) = mac {
                        log(&ctx, &format!("p2-mac-http build={MAC_API_BUILD}"));
                        if let Err(status) = ace_api::http1::serve_mac_mtls::<KeyedIntHttp>(
                            route,
                            mac.listen_slot,
                            mac.limit_ms,
                        )
                        .await
                        {
                            log(&ctx, &format!("p2-mac-http closed status={}", status.0));
                        }
                        return;
                    }
                    if let Err(e) = exercise(&ctx, slot, route).await {
                        log(&ctx, &format!("api-entry fixture-error {e}"));
                    }
                }
                Err(e) => log(
                    &ctx,
                    &format!(
                        "api-entry install-closed slot={} status={}",
                        slot.alias(),
                        e.0
                    ),
                ),
            }
        }))
    }

    fn handle(_: State<Self>, msg: Incoming) -> Handler {
        msg.reject(Status::DENIED)
    }
}

async fn exercise(
    ctx: &Context,
    slot: ApiSlot,
    route: ApiRoute<WriteKey, KeyValue>,
) -> Result<(), TypedRpcError> {
    // Synthetic local action: reuse S2's 5 s whole-request budget; there is no HTTP receipt here.
    let deadline = Instant::now() + Duration::from_secs(5);
    let target = route.target();
    let read = || ReadKey { key: KEY.into() };
    let write = |value| WriteKey {
        key: KEY.into(),
        value,
    };
    if slot == ApiSlot::Admin {
        match route.write_until(write(17), deadline)?.await {
            Ok(r) => log(
                ctx,
                &format!(
                    "api-entry write typed service ok value={} version={}",
                    r.value, r.version
                ),
            ),
            Err(TypedRpcError::Status(Status::PROTOCOL)) => {
                log(ctx, "api-entry write remote=2");
                return Ok(());
            }
            Err(e) => return Err(e),
        }
        let rejected = ctx
            .call_until(SEND_READ, target, read(), deadline, CEILING.into())?
            .await;
        return remote_rejection(ctx, rejected, "admin-read");
    }
    let mut dst = [0; CEILING as usize];
    let mut scratch = [0; 2048];
    let encoded = READ.encode_input(&read(), &mut dst, &mut scratch, ctx.limits_codec())?;
    match route.read_until(encoded, deadline)?.await {
        Ok(bytes) => read_result(ctx, &bytes, "read")?,
        Err(Status::PROTOCOL) => {
            log(ctx, "api-entry read remote=2");
            return Ok(());
        }
        Err(e) => return Err(e.into()),
    }
    if slot == ApiSlot::App {
        // 下列三次直接提交只用于区分两层拒绝；不是 ApiRoute 提供的写权。
        probe_host(ctx, target, write(0), deadline)?;
        let wrong_source = ctx
            .call_until(SEND_WRITE, target, write(0), deadline, CEILING.into())?
            .await;
        remote_rejection(ctx, wrong_source, "app-service-write")?;
        let wrong_entry = ctx
            .call_until(SEND_READ, target, read(), deadline, CEILING.into())?
            .await;
        remote_rejection(ctx, wrong_entry, "app-service-read")?;
        read_result(ctx, &route.read_until(encoded, deadline)?.await?, "reread")?;
    }
    Ok(())
}

fn read_result(ctx: &Context, data: &[u8], which: &str) -> Result<(), TypedRpcError> {
    let r = AceCodec::decode(data, ctx.limits_codec())?;
    let KeyValue { value, version } = r;
    log(
        ctx,
        &format!(
            "api-entry {which} raw bytes/bytes player-none ok value={value} version={version}"
        ),
    );
    Ok(())
}

fn remote_rejection<T>(
    ctx: &Context,
    r: Result<T, TypedRpcError>,
    tag: &str,
) -> Result<(), TypedRpcError> {
    if matches!(r, Err(TypedRpcError::Status(Status::PROTOCOL))) {
        log(ctx, &format!("api-entry probe {tag} remote=2"));
        Ok(())
    } else {
        Err(Status::PROTOCOL.into())
    }
}

fn probe_host(
    ctx: &Context,
    target: ServiceAddress,
    q: WriteKey,
    deadline: Instant,
) -> Result<(), TypedRpcError> {
    let mut dst = [0; CEILING as usize];
    let data = WRITE.encode_input(&q, &mut dst, &mut [0; 2048], ctx.limits_codec())?;
    let ms = deadline
        .saturating_duration_since(Instant::now())
        .as_millis();
    if ms == 0 {
        return Err(Status::TIMEOUT.into());
    }
    let result = ctx.raw_call_until(
        Outbound {
            destination: target.bits(),
            wire: WRITE_INPUT.descriptor().wire,
            body: Body {
                representation: Representation::Bytes,
                bytes: data.into(),
            },
            timeout_ms: u64::try_from(ms).unwrap_or(u64::MAX),
            reply: ReplyBudget {
                representation: Representation::Bytes,
                ceiling: CEILING.into(),
            },
            entry: Entry::Player {
                push_session: Default::default(),
            },
        },
        deadline,
    );
    if matches!(result, Err(Status::DENIED)) {
        log(ctx, "api-entry probe app-player-write submit=9");
        Ok(())
    } else {
        Err(Status::PROTOCOL.into())
    }
}
