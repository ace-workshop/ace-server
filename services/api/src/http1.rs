//! 固定 I 边的单连接 HTTP/1 适配。受保护 Mac 试件另行选编。

#[cfg(feature = "mac-mtls")]
mod mac_mtls;
#[cfg(feature = "mac-mtls")]
pub use mac_mtls::serve_mac_mtls;

use crate::{ApiRoute, ApiSlot, Call, deployment::wire_fields};
use ace_server_sdk::{
    Context, ManagedListener, ManagedStream, ServiceAddress, Status, Timer, TypedRpcError,
    native::HostOp,
};
use http_body_util::{BodyExt, Full};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Body, Bytes, Incoming},
    header::{self, HeaderValue},
    rt::{Read, ReadBufCursor, Write},
    server::conn::http1,
    service::service_fn,
};
use std::{
    convert::Infallible,
    future::{Future, poll_fn},
    io,
    num::NonZeroU64,
    pin::{Pin, pin},
    sync::{Arc, OnceLock},
    task::{Context as TaskContext, Poll, ready},
    time::{Duration, Instant, SystemTime},
};

const MAX_REQUEST_MS: u64 = 5000;
const MAX_HEADERS: usize = 32;
const MAX_HEADER_BYTES: usize = 4096;
// 锁定版 Hyper 的合法解析缓冲下限；头和 trailer 仍受独立的 4096 B 限制。
const PARSER_BYTES: usize = 8192;
const READ_CHUNK_BYTES: usize = 4096;
const MAX_BODY_BYTES: usize = 1024;
const MAX_REPLY_BYTES: usize = 1024;

/// 本机中性夹具的编解码，不给请求选择键、ACE 目的地或方法的入口。
pub trait Http1Kv {
    /// 原 typed `WriteKey`。
    type WriteKey: Send + 'static;
    /// 原成功响应 DTO。
    type Value: Send + 'static;

    /// 把唯一合成键编码为原 `ReadKey` Bytes；结果是实际长度。
    /// # Errors
    /// 原 codec 编码失败或缓冲不足时返回错误。
    fn encode_read(ctx: &Context, dst: &mut [u8]) -> Result<usize, TypedRpcError>;
    /// 从原 codec 解出 `ReadKey` 结果。
    /// # Errors
    /// 原 codec 拒绝响应时返回错误。
    fn decode_read(ctx: &Context, bytes: &[u8]) -> Result<Self::Value, TypedRpcError>;
    /// 仅从合成值构造包含固定键的原 `WriteKey`；不匹配的测试体返回空。
    fn decode_put(bytes: &[u8]) -> Option<Self::WriteKey>;
    /// 在给定缓冲写入本机夹具结果，返回实际长度；不是对外响应格式。
    /// # Errors
    /// 无法编码或缓冲不足时返回错误。
    fn encode_reply(value: &Self::Value, dst: &mut [u8]) -> Result<usize, TypedRpcError>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Read,
    Write,
}

/// 本条受认证末跳上的请求凭据：仅可信签发校验成功后可取得；无普通构造器。
/// 这是本库接收的证明，不是 token 格式、转发头或信任根。
pub struct VerifiedHttp1Credential {
    audience: &'static str,
    scope: Scope,
    valid_from: SystemTime,
    expires_at: SystemTime,
}

impl ApiSlot {
    fn http_identity(self) -> (&'static str, Scope) {
        match self {
            Self::App => ("p2-app-read", Scope::Read),
            Self::Third => ("p2-third-read", Scope::Read),
            Self::Admin => ("p2-admin-write", Scope::Write),
        }
    }
}

impl VerifiedHttp1Credential {
    fn authorizes(&self, slot: ApiSlot) -> bool {
        let (audience, scope) = slot.http_identity();
        let now = SystemTime::now();
        self.audience == audience
            && self.scope == scope
            && self.valid_from <= now
            && now < self.expires_at
    }
}

/// 只在同一条已认证末跳持有的请求凭据验证端。头部仅是原始输入，不是证明。
pub trait Http1CredentialVerifier: Send + Sync + 'static {
    /// 仅返回匹配本条末跳且由已信任签发者验证的本次请求证明；无证明返回空。
    fn verify(
        &self,
        headers: &HeaderMap,
        deadline: Instant,
    ) -> impl Future<Output = Option<VerifiedHttp1Credential>> + Send;
}

/// 不可绕过的认证结果，绑定原流和从该流建立的请求验证状态。
/// 只由库内具体验证端产生，不从 TCP 来源、地址或 HTTP 头构造它。
pub struct VerifiedHttp1Hop<I, V> {
    io: I,
    credentials: V,
}

/// 获准部署的末跳校验接缝；失败不回落明文。
pub trait Http1HopVerifier: Send + Sync + 'static {
    /// 由原受管流派生的已认证 HTTP 字节流。
    type Io: Read + Write + Unpin + Send + 'static;
    /// 绑定此末跳的凭据验证端。
    type Credentials: Http1CredentialVerifier;

    /// 仅在本代流校验通过后移交证明；认证与 HTTP 共用这个截止。
    /// # Errors
    /// 无末跳证明或流失效时返回错误，由本代连接任务收回原流。
    fn verify(
        &self,
        io: Http1Stream,
        deadline: Instant,
    ) -> impl Future<Output = Result<VerifiedHttp1Hop<Self::Io, Self::Credentials>, Status>> + Send;
}

/// 只能由获准接合点同时持有监听、原槽身份和可信校验端后封装的端点。
/// 无公开构造器；仅编入 `http1` 不会绑定或开放任何端点。
pub struct Http1Listener<V> {
    listener: ManagedListener,
    owner: ServiceAddress,
    boot: u64,
    slot: ApiSlot,
    limit_ms: NonZeroU64,
    verifier: Arc<V>,
}

impl<V: Http1HopVerifier> Http1Listener<V> {
    /// 用同次 V1 固定边接纳一条连接；只登记原 driver 的一个协议 Future。
    /// 返回成功只表示完成接纳和期限交接，不是 HTTP、ACE 或数据库工作成功。
    /// # Errors
    /// 槽/身份不匹配、原响应预留超界、接纳或计时能力失败时不推进协议。
    pub async fn accept<C: Http1Kv>(
        &mut self,
        route: &Arc<ApiRoute<C::WriteKey, C::Value>>,
    ) -> Result<(), Status> {
        self.accept_with_timer::<C>(route).await?
    }

    // 外层失败未交出原流；内层失败只撤这一条已交付的流。
    async fn accept_with_timer<C: Http1Kv>(
        &mut self,
        route: &Arc<ApiRoute<C::WriteKey, C::Value>>,
    ) -> Result<Result<(), Status>, Status> {
        if (self.owner, self.boot, self.slot) != (route.ctx.address(), route.ctx.boot(), route.slot)
        {
            return Err(Status::DENIED);
        }
        let reply_ceiling = match &route.call {
            Call::Read(m) => m.max_reply_bytes,
            Call::Write(_, ceiling) => *ceiling,
        };
        if reply_ceiling > MAX_REPLY_BYTES as u64 {
            return Err(Status::PROTOCOL);
        }

        let handoff = Arc::new(OnceLock::<(Instant, Timer)>::new());
        let staged = Arc::clone(&handoff);
        let verifier = Arc::clone(&self.verifier);
        let edge = Arc::clone(route);
        self.listener
            .accept(move |stream| async move {
                let Some((deadline, mut timer)) =
                    Arc::try_unwrap(staged).ok().and_then(OnceLock::into_inner)
                else {
                    // 计时未交付：仍由原任务销毁这条流，不读、不认证、不下跳。
                    return;
                };
                let io = Http1Stream { stream, deadline };
                let result = drive_until(deadline, Instant::now, timer.tick(), async {
                    let hop = verifier.verify(io, deadline).await?;
                    trace(&edge.ctx, "tls-verified");
                    serve(
                        hop,
                        edge.slot,
                        deadline,
                        |code| {
                            trace(
                                &edge.ctx,
                                &format!("response-selected status={}", code.as_u16()),
                            )
                        },
                        |request, at| dispatch::<C>(&edge, request, at),
                    )
                    .await
                })
                .await;
                // 只报告本地终态，不推断写入状态或对端收悉。
                let status = result.err().unwrap_or(Status::OK);
                trace(
                    &edge.ctx,
                    &format!("retired status={} at={:?}", status.0, Instant::now()),
                );
            })
            .await?;
        // SDK 同一 poll 内完成 Accept 与 stage；回调只在原 driver 后续轮询时执行。
        // 在这次成功交接的同步续段取时，先占 timer，再让待调度任务看到连接预算。
        let accepted = Instant::now();
        let deadline = accept_deadline(accepted, self.limit_ms);
        let handed_off = connection_timer_delay_ms(deadline, Instant::now())
            .and_then(|delay| route.ctx.timer(delay, 0))
            .and_then(|timer| handoff.set((deadline, timer)).map_err(|_| Status::PROTOCOL));
        let status = handed_off.as_ref().err().copied().unwrap_or(Status::OK);
        trace(
            &route.ctx,
            &format!("accepted timer-status={} at={accepted:?}", status.0),
        );
        Ok(handed_off)
    }
}

fn trace(ctx: &Context, event: &str) {
    if cfg!(feature = "mac-mtls") {
        ctx.command(HostOp::Log(
            0,
            format!("p2-mac-http {event}").as_str().into(),
        ));
    }
}

fn accept_deadline(accepted: Instant, limit_ms: NonZeroU64) -> Instant {
    accepted + Duration::from_millis(limit_ms.get().min(MAX_REQUEST_MS))
}

fn check_deadline(deadline: Instant) -> Result<(), Status> {
    (Instant::now() < deadline)
        .then_some(())
        .ok_or(Status::TIMEOUT)
}

fn remaining_ms(deadline: Instant, now: Instant) -> Result<u64, Status> {
    let ms = deadline.saturating_duration_since(now).as_millis();
    if ms == 0 {
        return Err(Status::TIMEOUT);
    }
    u64::try_from(ms).map_err(|_| Status::PROTOCOL)
}

fn connection_timer_delay_ms(deadline: Instant, now: Instant) -> Result<u64, Status> {
    // 宿主收到 TimerSet 才起算相对延迟；向上取整保证成功 tick 不早于原截止。
    let ms = deadline
        .saturating_duration_since(now)
        .as_nanos()
        .div_ceil(Duration::from_millis(1).as_nanos());
    if ms == 0 {
        return Err(Status::TIMEOUT);
    }
    u64::try_from(ms).map_err(|_| Status::PROTOCOL)
}

async fn drive_until<T>(
    deadline: Instant,
    now: impl Fn() -> Instant,
    expiry: impl Future<Output = Result<(), Status>>,
    work: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let mut expiry = pin!(expiry);
    let mut work = pin!(work);
    poll_fn(|cx| {
        if now() >= deadline {
            return Poll::Ready(Err(Status::TIMEOUT));
        }
        if let Poll::Ready(tick) = expiry.as_mut().poll(cx) {
            tick?;
            return Poll::Ready(Err(Status::TIMEOUT));
        }
        work.as_mut().poll(cx)
    })
    .await
}

/// 原受管字节流的 I/O 适配，只由本代连接任务创建和推进。
pub struct Http1Stream {
    stream: ManagedStream,
    deadline: Instant,
}

impl Http1Stream {
    fn check_time(&self) -> io::Result<()> {
        check_deadline(self.deadline).map_err(|_| io::ErrorKind::TimedOut.into())
    }
}

impl Read for Http1Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        mut dst: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        self.check_time()?;
        let mut initialized = [0; READ_CHUNK_BYTES];
        let limit = dst.remaining().min(initialized.len());
        if limit != 0 {
            let used = ready!(self.stream.poll_read(cx, &mut initialized[..limit]))
                .map_err(|_| io::ErrorKind::ConnectionAborted)?;
            dst.put_slice(&initialized[..used]);
        }
        Poll::Ready(Ok(()))
    }
}

impl Write for Http1Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check_time()?;
        self.stream
            .poll_write(cx, bytes)
            .map_err(|_| io::ErrorKind::ConnectionAborted.into())
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        // ManagedStream 没有用户态发送队列。
        Poll::Ready(self.check_time())
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        self.check_time()?;
        self.stream
            .poll_shutdown_write(cx)
            .map_err(|_| io::ErrorKind::ConnectionAborted.into())
    }
}

enum FixedRequest {
    Read,
    Write(Bytes),
}

async fn serve<I, V, F>(
    hop: VerifiedHttp1Hop<I, V>,
    slot: ApiSlot,
    deadline: Instant,
    observe_response: impl Fn(StatusCode),
    run: impl Fn(FixedRequest, Instant) -> F,
) -> Result<(), Status>
where
    I: Read + Write + Unpin,
    V: Http1CredentialVerifier,
    F: Future<Output = Result<Bytes, StatusCode>>,
{
    check_deadline(deadline)?;
    let VerifiedHttp1Hop { io, credentials } = hop;
    let service = service_fn(|request| {
        let (credentials, run, observe_response) = (&credentials, &run, &observe_response);
        async move {
            let r = request_result(request, slot, credentials, deadline, run).await;
            let mut response = match r {
                Ok(bytes) if bytes.len() <= MAX_REPLY_BYTES => Response::new(Full::new(bytes)),
                Ok(_) => empty_response(StatusCode::BAD_GATEWAY),
                Err(status) => empty_response(status),
            };
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
            if response.status() == StatusCode::METHOD_NOT_ALLOWED {
                response.headers_mut().insert(
                    header::ALLOW,
                    HeaderValue::from_static(if slot == ApiSlot::Admin { "PUT" } else { "GET" }),
                );
            }
            observe_response(response.status());
            Ok::<_, Infallible>(response)
        }
    });
    http1::Builder::new()
        .keep_alive(false)
        .header_read_timeout(None)
        .auto_date_header(false)
        .max_headers(MAX_HEADERS)
        .max_header_size(MAX_HEADER_BYTES)
        .max_buf_size(PARSER_BYTES)
        .serve_connection(io, service)
        .await
        .map_err(|_| Status::PROTOCOL)
}

fn empty_response(status: StatusCode) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::default());
    *response.status_mut() = status;
    response
}

async fn request_result<F>(
    request: Request<Incoming>,
    slot: ApiSlot,
    verifier: &impl Http1CredentialVerifier,
    deadline: Instant,
    run: impl FnOnce(FixedRequest, Instant) -> F,
) -> Result<Bytes, StatusCode>
where
    F: Future<Output = Result<Bytes, StatusCode>>,
{
    check_deadline(deadline).map_err(rpc_error_from_status)?;
    let (head, body) = request.into_parts();
    let credential = verifier
        .verify(&head.headers, deadline)
        .await
        .filter(|c| c.authorizes(slot))
        .ok_or(StatusCode::FORBIDDEN)?;
    check_deadline(deadline).map_err(rpc_error_from_status)?;
    if head.uri.scheme().is_some()
        || head.uri.authority().is_some()
        || head.uri.path_and_query().map(|p| p.as_str()) != Some("/p2/value")
    {
        return Err(StatusCode::NOT_FOUND);
    }
    if head.headers.contains_key(header::UPGRADE) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let request = match (slot, head.method) {
        (ApiSlot::App | ApiSlot::Third, Method::GET) if body.is_end_stream() => FixedRequest::Read,
        (ApiSlot::App | ApiSlot::Third, Method::GET) => return Err(StatusCode::BAD_REQUEST),
        (ApiSlot::Admin, Method::PUT) => FixedRequest::Write(put_body(body).await?),
        _ => return Err(StatusCode::METHOD_NOT_ALLOWED),
    };
    if !credential.authorizes(slot) {
        return Err(StatusCode::FORBIDDEN);
    }
    remaining_ms(deadline, Instant::now()).map_err(rpc_error_from_status)?;
    run(request, deadline).await
}

async fn put_body(mut body: Incoming) -> Result<Bytes, StatusCode> {
    if body.size_hint().lower() > MAX_BODY_BYTES as u64 {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let mut data = Vec::with_capacity(MAX_BODY_BYTES);
    while let Some(frame) = body.frame().await {
        let chunk = frame
            .map_err(|_| StatusCode::BAD_REQUEST)?
            .into_data()
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        if chunk.len() > MAX_BODY_BYTES - data.len() {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        data.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(data))
}

async fn dispatch<C: Http1Kv>(
    edge: &ApiRoute<C::WriteKey, C::Value>,
    request: FixedRequest,
    deadline: Instant,
) -> Result<Bytes, StatusCode> {
    let mut reply = [0; MAX_REPLY_BYTES];
    let len = match request {
        FixedRequest::Read => {
            let mut request = [0; MAX_BODY_BYTES];
            let len = C::encode_read(&edge.ctx, &mut request).map_err(rpc_error)?;
            let bytes = request.get(..len).ok_or(StatusCode::BAD_GATEWAY)?;
            let call = edge
                .read_until(bytes, deadline)
                .map_err(rpc_error_from_status)?;
            trace_submission(edge);
            let result = call.await.map_err(rpc_error_from_status)?;
            if result.len() > MAX_REPLY_BYTES {
                return Err(StatusCode::BAD_GATEWAY);
            }
            let value = C::decode_read(&edge.ctx, &result).map_err(rpc_error)?;
            C::encode_reply(&value, &mut reply).map_err(rpc_error)?
        }
        FixedRequest::Write(bytes) => {
            let input = C::decode_put(&bytes).ok_or(StatusCode::BAD_REQUEST)?;
            let call = edge.write_until(input, deadline).map_err(rpc_error)?;
            trace_submission(edge);
            let value = call.await.map_err(rpc_error)?;
            C::encode_reply(&value, &mut reply).map_err(rpc_error)?
        }
    };
    let bytes = reply.get(..len).ok_or(StatusCode::BAD_GATEWAY)?;
    Ok(Bytes::copy_from_slice(bytes))
}

fn trace_submission<Q, R>(edge: &ApiRoute<Q, R>) {
    let (entry, wire) = match &edge.call {
        Call::Read(m) => ("player-none", m.wire),
        Call::Write(m, _) => ("service", m.descriptor().wire),
    };
    trace(
        &edge.ctx,
        &format!(
            "submitted target={} {}",
            edge.target.bits(),
            wire_fields(entry, wire)
        ),
    );
}

fn rpc_error_from_status(status: Status) -> StatusCode {
    rpc_error(status.into())
}

fn rpc_error(error: TypedRpcError) -> StatusCode {
    match error {
        TypedRpcError::Status(Status::TIMEOUT) => StatusCode::GATEWAY_TIMEOUT,
        TypedRpcError::Status(
            Status::BUSY | Status::UNREACHABLE | Status::STOPPED | Status::NOT_READY,
        ) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::BAD_GATEWAY,
    }
}

#[cfg(test)]
mod tests;
