#[cfg(feature = "mac-witness")]
use crate::mac_witness::CommitClose;
use ace_server_sdk::{Context, ManagedStream, Status};
use deadpool::managed::{
    self, Manager, Metrics, Object, Pool, PoolError, RecycleError, RecycleResult,
};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, ServerName, pem::PemObject},
};
use std::{
    future::{Future, poll_fn},
    io,
    pin::{Pin, pin},
    sync::{Arc, Mutex, MutexGuard},
    task::{Context as TaskContext, Poll, ready},
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::oneshot,
};
use tokio_postgres::{
    Client, Config,
    config::SslMode,
    tls::{ChannelBinding, TlsConnect, TlsStream},
};
use tokio_rustls::TlsConnector;

pub(crate) struct VerifiedTls {
    connector: TlsConnector,
    name: ServerName<'static>,
}
impl VerifiedTls {
    pub(crate) fn new(name: String, ca_pem: &str) -> Result<Self, Status> {
        let name = ServerName::try_from(name).map_err(|_| Status::PROTOCOL)?;
        if !matches!(name, ServerName::DnsName(_)) {
            return Err(Status::PROTOCOL);
        }
        let ca_pem = ca_pem.trim();
        if !ca_pem.starts_with("-----BEGIN CERTIFICATE-----")
            || !ca_pem.ends_with("-----END CERTIFICATE-----")
            || ca_pem.matches("-----BEGIN ").count() != 1
        {
            return Err(Status::PROTOCOL);
        }
        let cert =
            CertificateDer::from_pem_slice(ca_pem.as_bytes()).map_err(|_| Status::PROTOCOL)?;
        let mut roots = RootCertStore::empty();
        roots.add(cert).map_err(|_| Status::PROTOCOL)?;
        let config =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| Status::PROTOCOL)?
                .with_root_certificates(roots)
                .with_no_client_auth();
        Ok(Self {
            connector: TlsConnector::from(Arc::new(config)),
            name,
        })
    }
}

// 只适配 connect_raw 的泛型流；不构造 Socket、系统信任库或 Tokio runtime。
struct PgTls {
    io: tokio_rustls::client::TlsStream<ByteStream>,
    link: StreamControl,
}
impl TlsConnect<ByteStream> for VerifiedTls {
    type Stream = PgTls;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<PgTls>> + Send>>;

    fn connect(self, stream: ByteStream) -> Self::Future {
        let link = stream.link.clone();
        let handshake = self.connector.connect(self.name, stream);
        Box::pin(async { handshake.await.map(|io| PgTls { io, link }) })
    }
}
impl TlsStream for PgTls {
    fn channel_binding(&self) -> ChannelBinding {
        // 原验收需要显式 CA/主机名的端到端 TLS，不实现 SCRAM-PLUS 的证书签名摘要推导。
        ChannelBinding::none()
    }
}
impl AsyncRead for PgTls {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let filled = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        self.link.lock().commit.observe(&buf.filled()[filled..])?;
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for PgTls {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommitCompletion {
    Committed,
    RolledBack,
}

#[derive(Clone, Copy, Default)]
enum CommitPhase {
    #[default]
    Idle,
    Command,
    Ready(CommitCompletion),
    Complete(CommitCompletion),
    Invalid,
}

// PG 驱动不给调用方完成标签或事务状态。只在同一 TLS 返回流跟踪帧边界，
// 并对已选中的 COMMIT 比较两个定长消息；不存储正文、不发协议消息。
#[derive(Default)]
struct CommitObserver {
    header: [u8; 5],
    header_used: usize,
    body_left: usize,
    expected_body: Option<(&'static [u8], CommitPhase)>,
    last_ready: bool,
    phase: CommitPhase,
    #[cfg(feature = "mac-witness")]
    backend_pid: [u8; 4],
}
impl CommitObserver {
    #[cfg(feature = "mac-witness")]
    fn receipt_absent_at_close(&self) -> Option<bool> {
        // Command 未见同步帧头才是无回执；半个 ErrorResponse 或完成标签也不是。
        (!matches!(self.phase, CommitPhase::Idle))
            .then_some(matches!(self.phase, CommitPhase::Command) && self.at_ready())
    }

    fn arm(&mut self) -> Result<(), Status> {
        if !matches!(self.phase, CommitPhase::Idle) || !self.at_ready() {
            return Err(Status::PROTOCOL);
        }
        self.phase = CommitPhase::Command;
        Ok(())
    }

    fn take_completion(&mut self) -> Option<CommitCompletion> {
        if let CommitPhase::Complete(completion) = self.phase
            && self.at_ready()
        {
            self.phase = CommitPhase::Idle;
            Some(completion)
        } else {
            None
        }
    }

    fn at_ready(&self) -> bool {
        self.last_ready && (self.header_used == 0 || Self::is_async(self.header[0]))
    }

    fn is_async(tag: u8) -> bool {
        // 与锁定驱动的 PostgresCodec 相同：Notice、Notification、ParameterStatus。
        matches!(tag, b'N' | b'A' | b'S')
    }

    fn observe(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            if self.header_used < self.header.len() {
                let len = bytes.len().min(self.header.len() - self.header_used);
                let (header, rest) = bytes.split_at(len);
                self.header[self.header_used..self.header_used + len].copy_from_slice(header);
                self.header_used += len;
                bytes = rest;
                if self.header_used < self.header.len() {
                    break;
                }
                self.start_frame()?;
            }
            let len = self.body_left.min(bytes.len());
            let (body, rest) = bytes.split_at(len);
            #[cfg(feature = "mac-witness")]
            if self.header == [b'K', 0, 0, 0, 12] && self.body_left > 4 {
                // 锁定驱动使用协议 3.0：BackendKeyData 仅复制 PID 前缀，不取取消密钥。
                let offset = 8 - self.body_left;
                let pid_bytes = body.len().min(4 - offset);
                self.backend_pid[offset..offset + pid_bytes].copy_from_slice(&body[..pid_bytes]);
            }
            if let Some((expected, _)) = self.expected_body.as_mut() {
                if let Some(tail) = expected.strip_prefix(body) {
                    *expected = tail;
                } else {
                    self.expected_body = None;
                    self.phase = CommitPhase::Invalid;
                }
            }
            self.body_left -= len;
            bytes = rest;
            if self.body_left == 0 {
                if let Some((_, next)) = self.expected_body.take() {
                    self.phase = next;
                }
                self.header_used = 0;
            }
        }
        Ok(())
    }

    fn start_frame(&mut self) -> io::Result<()> {
        let [tag, a, b, c, d] = self.header;
        self.body_left = usize::try_from(i32::from_be_bytes([a, b, c, d]))
            .ok()
            .and_then(|len| len.checked_sub(4))
            .ok_or(io::ErrorKind::InvalidData)?;
        if Self::is_async(tag) {
            return Ok(());
        }
        self.last_ready = tag == b'Z' && self.body_left == 1;
        if matches!(self.phase, CommitPhase::Idle | CommitPhase::Invalid) {
            return Ok(());
        }
        const COMMIT: &[u8] = b"COMMIT\0";
        const ROLLBACK: &[u8] = b"ROLLBACK\0";
        let expected = match (self.phase, tag) {
            (CommitPhase::Command, b'C') if self.body_left == COMMIT.len() => {
                Some((COMMIT, CommitPhase::Ready(CommitCompletion::Committed)))
            }
            (CommitPhase::Command, b'C') if self.body_left == ROLLBACK.len() => {
                Some((ROLLBACK, CommitPhase::Ready(CommitCompletion::RolledBack)))
            }
            (CommitPhase::Ready(completion), b'Z') if self.body_left == 1 => {
                Some((b"I".as_slice(), CommitPhase::Complete(completion)))
            }
            _ => None,
        };
        if expected.is_none() {
            self.phase = CommitPhase::Invalid;
        }
        self.expected_body = expected;
        Ok(())
    }
}

struct Link {
    stream: Option<ManagedStream>,
    deadline: Option<Instant>,
    commit: CommitObserver,
    #[cfg(feature = "mac-witness")]
    commit_close: Option<CommitClose>,
}
#[derive(Clone)]
struct StreamControl(Arc<Mutex<Link>>);
impl StreamControl {
    fn lock(&self) -> MutexGuard<'_, Link> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn close(&self) {
        #[cfg(not(feature = "mac-witness"))]
        {
            let stream = self.lock().stream.take();
            drop(stream); // 原 driver 内立即撤流，不等 Connection 被再次 poll。
        }
        #[cfg(feature = "mac-witness")]
        {
            let (stream, witness) = {
                let mut link = self.lock();
                let stream = link.stream.take();
                let witness = link.commit_close.take().and_then(|witness| {
                    let absent = link.commit.receipt_absent_at_close()?;
                    Some((witness, i32::from_be_bytes(link.commit.backend_pid), absent))
                });
                (stream, witness)
            };
            match (stream, witness) {
                (Some(stream), Some((witness, pid, absent))) => {
                    // consuming close 与原 Drop 调同一个 StreamOp::Close；不增加读写或再 poll。
                    let before = Instant::now();
                    witness.closed(pid, absent, before, stream.close());
                }
                (stream, _) => drop(stream),
            }
        }
    }
    fn deadline(&self, at: Option<Instant>) {
        self.lock().deadline = at;
    }
    fn io<T>(
        &self,
        op: impl FnOnce(&mut ManagedStream) -> Poll<Result<T, Status>>,
    ) -> Poll<io::Result<T>> {
        let mut stream = {
            let mut link = self.lock();
            if link.deadline.is_some_and(|at| Instant::now() >= at) {
                return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
            }
            link.stream.take().ok_or(io::ErrorKind::NotConnected)?
        };
        let result = op(&mut stream);
        // 池借户与协议 Future 都由同一排他 driver 串行 poll；这里没有暂停点。
        self.lock().stream = Some(stream);
        result.map(|result| result.map_err(|_| io::ErrorKind::ConnectionAborted.into()))
    }
}

struct ByteStream {
    link: StreamControl,
    // PG 原驱动会累计不完整帧与 ParameterStatus；整个连接的接收账不随借还清零。
    read_left: usize,
}
impl Drop for ByteStream {
    fn drop(&mut self) {
        self.link.close();
    }
}
impl AsyncRead for ByteStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.read_left == 0 {
            return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
        }
        let dst = buf.initialize_unfilled_to(buf.remaining().min(self.read_left));
        let n = ready!(self.link.io(|stream| stream.poll_read(cx, dst)))?;
        self.read_left -= n;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for ByteStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.link.io(|stream| stream.poll_write(cx, src))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        // ManagedStream 无用户态发送队列；TLS 的缓冲由上层先推进，不表示对端收悉。
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        self.link.io(|stream| stream.poll_shutdown_write(cx))
    }
}

struct DriverLease {
    link: StreamControl,
    _stop: oneshot::Sender<()>,
}
impl Drop for DriverLease {
    fn drop(&mut self) {
        self.link.close();
        // 随后丢弃 stop 写端，唤醒原协议槽丢 Connection，包括没有 socket Waker 的情况。
    }
}

pub(crate) struct Session {
    client: Client,
    driver: DriverLease,
}
impl Session {
    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    #[cfg(feature = "mac-witness")]
    pub(crate) fn witness_commit_close(&self, witness: CommitClose) {
        self.driver.link.lock().commit_close = Some(witness);
    }

    pub(crate) fn arm_commit(&self) -> Result<(), Status> {
        if self.client.is_closed() {
            return Err(Status::UNREACHABLE);
        }
        // 同一借户已消费 UPDATE 的 ReadyForQuery，未命名语句无额外 Close 请求。
        self.driver.link.lock().commit.arm()
    }

    pub(crate) fn take_commit_completion(&self) -> Option<CommitCompletion> {
        self.driver.link.lock().commit.take_completion()
    }
}
struct Options {
    pg: Config,
    tls: VerifiedTls,
}

pub(crate) struct PgPoolManager {
    ctx: Context,
    dial_slot: u16,
    options: Arc<Options>,
}
impl PgPoolManager {
    pub(crate) fn pool(
        ctx: Context,
        dial_slot: u16,
        connections: usize,
        mut pg: Config,
        tls: VerifiedTls,
    ) -> Result<PgPool, Status> {
        pg.ssl_mode(SslMode::Require);
        Pool::builder(Self {
            ctx,
            dial_slot,
            options: Arc::new(Options { pg, tls }),
        })
        .max_size(connections)
        .build()
        .map_err(|_| Status::PROTOCOL)
    }

    async fn connect(&self, deadline: Instant) -> Result<Session, Status> {
        super::remaining_ms(deadline)?;
        let (delivery, connected) = oneshot::channel();
        let (stop, cancelled) = oneshot::channel();
        let link = StreamControl(Arc::new(Mutex::new(Link {
            stream: None,
            deadline: Some(deadline),
            commit: CommitObserver::default(),
            #[cfg(feature = "mac-witness")]
            commit_close: None,
        })));
        let driver = DriverLease {
            link: link.clone(),
            _stop: stop,
        };
        let options = Arc::clone(&self.options);
        let read_left = self.ctx.limits_codec().wire_bytes;
        self.ctx
            .stream_dial(self.dial_slot, move |stream| {
                drive(stream, link, options, read_left, delivery, cancelled)
            })
            .await?;
        // TCP 成功只表示已登记；等同一驱动的协议任务完成认证，再交 Client。
        let client = connected.await.map_err(|_| Status::UNREACHABLE)??;
        Ok(Session { client, driver })
    }
}

async fn drive(
    stream: ManagedStream,
    link: StreamControl,
    options: Arc<Options>,
    read_left: usize,
    delivery: oneshot::Sender<Result<Client, Status>>,
    mut stop: oneshot::Receiver<()>,
) {
    let mut work = pin!(async move {
        link.lock().stream = Some(stream);
        let io = ByteStream { link, read_left };
        let tls = VerifiedTls {
            connector: options.tls.connector.clone(),
            name: options.tls.name.clone(),
        };
        let Ok((client, mut connection)) = options.pg.connect_raw(io, tls).await else {
            // 不输出透传的 PG 错误、证书细节、连接参数或认证原文。
            let _ = delivery.send(Err(Status::UNREACHABLE)); // 借户若已取消，无需另报。
            return;
        };
        if delivery.send(Ok(client)).is_err() {
            return;
        }
        // 用 poll_message 跳过通知而不调用 upstream Future 的 notice 明文日志。
        poll_fn(|cx| match connection.poll_message(cx) {
            Poll::Ready(Some(Ok(_))) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Ready(None | Some(Err(_))) => Poll::Ready(()),
            Poll::Pending => Poll::Pending,
        })
        .await;
    });
    poll_fn(|cx| {
        if Pin::new(&mut stop).poll(cx).is_ready() {
            return Poll::Ready(());
        }
        work.as_mut().poll(cx)
    })
    .await;
}

pub(crate) type PgPool = Pool<PgPoolManager>;
impl Manager for PgPoolManager {
    type Type = Option<Session>;
    type Error = Status;

    async fn create(&self) -> Result<Self::Type, Status> {
        // 先借真实容量；只有借户持原请求截止才可把本槽变成实际 PG 连接。
        Ok(None)
    }

    async fn recycle(&self, obj: &mut Self::Type, _: &Metrics) -> RecycleResult<Status> {
        // 只有完整处理 ReadyForQuery 的借户可归还；连接已故障时立即淘汰。
        if obj
            .as_ref()
            .is_none_or(|session| session.client.is_closed())
        {
            Err(RecycleError::Backend(Status::UNREACHABLE))
        } else {
            Ok(())
        }
    }
}

pub(crate) struct Checkout(Option<Object<PgPoolManager>>);
impl Checkout {
    #[cfg(feature = "mac-witness")]
    pub(crate) fn id(&self) -> Option<managed::ObjectId> {
        self.0.as_ref().map(Object::id)
    }

    pub(crate) async fn borrow(pool: &PgPool) -> Result<Self, Status> {
        let handle = pool.get().await.map_err(|error| match error {
            PoolError::Backend(status) => status,
            PoolError::Closed => Status::STOPPED,
            PoolError::Timeout(_) => Status::TIMEOUT,
            PoolError::NoRuntimeSpecified | PoolError::PostCreateHook(_) => Status::PROTOCOL,
        })?;
        Ok(Self(Some(handle)))
    }
    pub(crate) async fn session(
        &mut self,
        manager: &PgPoolManager,
        deadline: Instant,
    ) -> Result<&Session, Status> {
        super::remaining_ms(deadline)?; // 池等待若已耗尽，不拨出、不开始 SQL。
        let slot = self.0.as_mut().ok_or(Status::PROTOCOL)?;
        if slot.is_none() {
            **slot = Some(manager.connect(deadline).await?);
        }
        let session = (**slot).as_ref().ok_or(Status::PROTOCOL)?;
        session.driver.link.deadline(Some(deadline));
        Ok(session)
    }
    pub(crate) fn completed(mut self) {
        if let Some(session) = self.0.as_ref().and_then(|slot| (**slot).as_ref())
            && !session.client.is_closed()
        {
            session.driver.link.deadline(None);
            drop(self.0.take()); // 只有已对账成功、仍活的连接可以回池。
        }
    }
}
impl Drop for Checkout {
    fn drop(&mut self) {
        if let Some(object) = self.0.take() {
            drop(managed::Object::take(object));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IN_TRANSACTION: &[u8] = b"Z\0\0\0\x05T";
    const COMMIT: &[u8] = b"C\0\0\0\x0bCOMMIT\0";
    const ROLLBACK: &[u8] = b"C\0\0\0\x0dROLLBACK\0";
    const IDLE: &[u8] = b"Z\0\0\0\x05I";

    #[test]
    fn commit_observer_distinguishes_tag_and_idle_ready_across_reads() {
        const PARAMETER_STATUS: &[u8] = b"S\0\0\0\x08a\0b\0";
        for (tag, outcome) in [
            (COMMIT, CommitCompletion::Committed),
            (ROLLBACK, CommitCompletion::RolledBack),
        ] {
            let mut observer = CommitObserver::default();
            observer.observe(IN_TRANSACTION).unwrap();
            observer.observe(&PARAMETER_STATUS[..2]).unwrap();
            observer.arm().unwrap(); // 上一次 Ready 后不必等异步帧收全。
            for chunk in [&PARAMETER_STATUS[2..], tag, PARAMETER_STATUS]
                .concat()
                .chunks(3)
            {
                observer.observe(chunk).unwrap();
            }
            assert_eq!(observer.take_completion(), None); // 仅收到标签尚未干净。
            observer.observe(&IDLE[..5]).unwrap();
            assert_eq!(observer.take_completion(), None);
            observer.observe(&IDLE[5..]).unwrap();
            assert_eq!(observer.take_completion(), Some(outcome));
            assert_eq!(observer.take_completion(), None);
        }
    }

    #[test]
    fn commit_observer_rejects_stale_unordered_or_nonexact_evidence() {
        let mut observer = CommitObserver::default();
        observer.observe(IN_TRANSACTION).unwrap();
        observer.observe(&COMMIT[..1]).unwrap();
        assert_eq!(observer.arm(), Err(Status::PROTOCOL)); // 旧同步帧不能跨 arm。

        for response in [
            IDLE.to_vec(),
            [IDLE, COMMIT, IDLE].concat(),
            [COMMIT, IN_TRANSACTION].concat(),
            [b"C\0\0\0\x0cCOMMIT\0X".as_slice(), IDLE].concat(),
            [b"N\0\0\0\x0f".as_slice(), COMMIT, IDLE].concat(), // 正文子串不是帧。
            [COMMIT, IDLE, &COMMIT[..1]].concat(),
        ] {
            let mut observer = CommitObserver::default();
            observer.observe(&[COMMIT, IDLE].concat()).unwrap();
            observer.arm().unwrap(); // 上一笔更早完整的成功不能充当这一笔。
            observer.observe(&response).unwrap();
            assert_eq!(observer.take_completion(), None);
        }
    }

    #[cfg(feature = "mac-witness")]
    #[test]
    fn commit_close_observer_rejects_received_or_partial_sync_reply() {
        let mut observer = CommitObserver::default();
        for chunk in b"K\0\0\0\x0c\0\0\x01\x23\0\0\0\0".chunks(2) {
            observer.observe(chunk).unwrap();
        }
        assert_eq!(i32::from_be_bytes(observer.backend_pid), 0x123);
        observer.observe(IN_TRANSACTION).unwrap();
        assert_eq!(observer.receipt_absent_at_close(), None);
        observer.arm().unwrap();
        assert_eq!(observer.receipt_absent_at_close(), Some(true));
        observer.observe(b"N\0\0\0\x05\0").unwrap();
        assert_eq!(observer.receipt_absent_at_close(), Some(true));
        observer.observe(b"E").unwrap();
        assert_eq!(observer.receipt_absent_at_close(), Some(false));
        observer.observe(b"\0\0\0\x05\0").unwrap();
        assert_eq!(observer.receipt_absent_at_close(), Some(false));

        let mut other = CommitObserver::default();
        other.observe(IN_TRANSACTION).unwrap();
        other.arm().unwrap();
        other.observe(COMMIT).unwrap();
        assert_eq!(other.receipt_absent_at_close(), Some(false));
    }

    #[test]
    fn verified_tls_rejects_ip_and_invalid_ca() {
        assert!(VerifiedTls::new("127.0.0.1".into(), "not a PEM").is_err());
        assert!(
            VerifiedTls::new(
                "pg.invalid".into(),
                "-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----"
            )
            .is_err()
        );
    }
}
