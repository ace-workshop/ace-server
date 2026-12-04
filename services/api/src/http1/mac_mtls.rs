//! 只给原同机 I 试件：同一条受管 TCP 流内核客户端证书，再交 HTTP。
use super::{
    ApiRoute, ApiSlot, Future, HeaderMap, Http1CredentialVerifier, Http1HopVerifier, Http1Kv,
    Http1Listener, Http1Stream, Instant, NonZeroU64, PARSER_BYTES, Read, ReadBufCursor, Status,
    SystemTime, TaskContext, VerifiedHttp1Credential, VerifiedHttp1Hop, Write, check_deadline,
    trace,
};
use rustls::{
    HandshakeKind, RootCertStore, ServerConfig,
    client::{WebPkiServerVerifier, danger::ServerCertVerifier},
    crypto::ring,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject},
    server::{NoServerSessionStorage, WebPkiClientVerifier},
};
use sha2::{Digest, Sha256};
use std::{
    future::ready as immediate,
    io,
    num::NonZeroU16,
    pin::Pin,
    sync::Arc,
    task::{Poll, ready},
    time::{Duration, UNIX_EPOCH},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

const MAC_NODE: u16 = 21001;
const SERVER_NAME: &str = "api.p2-i.invalid";
const PEM_LIMIT: usize = 16 * 1024;
const IDENTITIES: [(ApiSlot, &str, &str); 3] = [
    (ApiSlot::App, "ACE_P2_I_APP_LEAF", "ACE_P2_I_APP_WINDOW"),
    (
        ApiSlot::Third,
        "ACE_P2_I_THIRD_LEAF",
        "ACE_P2_I_THIRD_WINDOW",
    ),
    (
        ApiSlot::Admin,
        "ACE_P2_I_ADMIN_LEAF",
        "ACE_P2_I_ADMIN_WINDOW",
    ),
];

/// 仅为 Mac 的原 API 槽，在已装入本次 V1 固定边后运行独占 mTLS 接入。
/// 可信测试部署从本进程的固定 `ACE_P2_I_*` 输入传递私有签发材料；请求不能改变这些输入。
/// 返回不交出监听、流或身份构造能力；关闭仍由原 Actor 负责。
/// # Errors
/// 非本机试件槽、缺端点/流容量、证书材料无效或绑定失败均关闭；不回落明文。
pub async fn serve_mac_mtls<C: Http1Kv>(
    route: ApiRoute<C::WriteKey, C::Value>,
    listen_slot: NonZeroU16,
    limit_ms: NonZeroU64,
) -> Result<(), Status> {
    let ctx = &route.ctx;
    if !cfg!(target_os = "macos")
        || ctx.address().node().get() != MAC_NODE
        || ctx.limits().stream_tasks != 1
    {
        return Err(Status::DENIED);
    }
    let verifier = Arc::new(Mtls::load(|name| {
        std::env::var(name).map_err(|_| Status::DENIED)
    })?);
    let listener = ctx.stream_listen(listen_slot.get())?;
    trace(
        ctx,
        &format!("armed slot={} port={}", route.slot.alias(), listener.port()),
    );
    let mut endpoint = Http1Listener {
        listener,
        owner: ctx.address(),
        boot: ctx.boot(),
        slot: route.slot,
        limit_ms,
        verifier,
    };
    let route = Arc::new(route);
    loop {
        // timer 失败时，原协议槽只回收当条未认证的流，下一次 accept 仍等原容量。
        let _connection_timer = endpoint.accept_with_timer::<C>(&route).await?;
    }
}

#[derive(Clone, Copy)]
struct Window {
    start: Duration,
    end: Duration,
}
impl Window {
    fn parse(text: &str) -> Result<Self, Status> {
        let (start, end) = text.split_once(':').ok_or(Status::DENIED)?;
        let seconds = |s: &str| -> Result<Duration, Status> {
            if s.is_empty() || s.len() > 12 || !s.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Status::DENIED);
            }
            Ok(Duration::from_secs(s.parse().map_err(|_| Status::DENIED)?))
        };
        let window = Self {
            start: seconds(start)?,
            end: seconds(end)?,
        };
        (window.start < window.end && UNIX_EPOCH.checked_add(window.end).is_some())
            .then_some(window)
            .ok_or(Status::DENIED)
    }

    fn contains(self, now: Duration) -> bool {
        self.start <= now && now < self.end
    }
}

struct Enrollment {
    fingerprint: [u8; 32],
    slot: ApiSlot,
    window: Window,
}

struct Mtls {
    acceptor: TlsAcceptor,
    enrollments: [Enrollment; 3],
}

fn single_pem<T: PemObject>(text: &str) -> Result<T, Status> {
    let text = text.trim();
    if text.len() > PEM_LIMIT
        || !text.starts_with("-----BEGIN ")
        || !text.ends_with("-----")
        || text.matches("-----BEGIN ").count() != 1
    {
        return Err(Status::DENIED);
    }
    T::from_pem_slice(text.as_bytes()).map_err(|_| Status::DENIED)
}

impl Mtls {
    fn load(read: impl Fn(&str) -> Result<String, Status>) -> Result<Self, Status> {
        let ca: CertificateDer<'static> = single_pem(&read("ACE_P2_I_HTTP_CA")?)?;
        let server: CertificateDer<'static> = single_pem(&read("ACE_P2_I_SERVER_LEAF")?)?;
        let key: PrivateKeyDer<'static> = single_pem(&read("ACE_P2_I_SERVER_KEY")?)?;
        let mut roots = RootCertStore::empty();
        roots.add(ca).map_err(|_| Status::DENIED)?;
        let roots = Arc::new(roots);
        let provider = Arc::new(ring::default_provider());
        let server_verifier =
            WebPkiServerVerifier::builder_with_provider(Arc::clone(&roots), Arc::clone(&provider))
                .build()
                .map_err(|_| Status::DENIED)?;
        let name = ServerName::try_from(SERVER_NAME).map_err(|_| Status::DENIED)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Status::DENIED)?;
        server_verifier
            .verify_server_cert(&server, &[], &name, &[], UnixTime::since_unix_epoch(now))
            .map_err(|_| Status::DENIED)?;
        let clients = WebPkiClientVerifier::builder_with_provider(roots, Arc::clone(&provider))
            .build()
            .map_err(|_| Status::DENIED)?;
        let bind = |(slot, leaf_name, window_name)| -> Result<Enrollment, Status> {
            let leaf: CertificateDer<'static> = single_pem(&read(leaf_name)?)?;
            let window = Window::parse(&read(window_name)?)?;
            if !window.contains(now) {
                return Err(Status::DENIED);
            }
            // 签发助手取实际证书日期；再用同一 WebPKI 验证器核此区间不能扩大叶证书的有效期。
            for at in [window.start, now, window.end] {
                clients
                    .verify_client_cert(&leaf, &[], UnixTime::since_unix_epoch(at))
                    .map_err(|_| Status::DENIED)?;
            }
            Ok(Enrollment {
                fingerprint: Sha256::digest(leaf.as_ref()).into(),
                slot,
                window,
            })
        };
        let [app, third, admin] = IDENTITIES.map(bind);
        let enrollments = [app?, third?, admin?];
        if !distinct(&enrollments) {
            return Err(Status::DENIED);
        }
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| Status::DENIED)?
            .with_client_cert_verifier(clients)
            .with_single_cert(vec![server], key)
            .map_err(|_| Status::DENIED)?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        config.session_storage = Arc::new(NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        config.max_early_data_size = 0;
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            enrollments,
        })
    }
}

fn distinct(rows: &[Enrollment; 3]) -> bool {
    let [a, b, c] = rows.each_ref().map(|row| row.fingerprint);
    a != b && a != c && b != c
}

fn enrollment_for_peer<'a>(
    enrollments: &'a [Enrollment; 3],
    peer_certificates: Option<&[CertificateDer<'_>]>,
) -> Result<&'a Enrollment, Status> {
    // 只在已完成且核验的握手后调用；rustls 的首项是验过持钥的叶，链尾不参与登记匹配。
    let Some([leaf, ..]) = peer_certificates else {
        return Err(Status::DENIED);
    };
    let fingerprint: [u8; 32] = Sha256::digest(leaf.as_ref()).into();
    enrollments
        .iter()
        .find(|e| e.fingerprint == fingerprint)
        .ok_or(Status::DENIED)
}

struct ConnectionCredential(VerifiedHttp1Credential);
impl Http1CredentialVerifier for ConnectionCredential {
    fn verify(
        &self,
        _: &HeaderMap,
        _: Instant,
    ) -> impl Future<Output = Option<VerifiedHttp1Credential>> + Send {
        let VerifiedHttp1Credential {
            audience,
            scope,
            valid_from,
            expires_at,
        } = self.0;
        immediate(Some(VerifiedHttp1Credential {
            audience,
            scope,
            valid_from,
            expires_at,
        }))
    }
}

impl Http1HopVerifier for Mtls {
    type Io = TlsHttpIo;
    type Credentials = ConnectionCredential;

    async fn verify(
        &self,
        io: Http1Stream,
        deadline: Instant,
    ) -> Result<VerifiedHttp1Hop<Self::Io, Self::Credentials>, Status> {
        let io = self
            .acceptor
            .accept_with(io, |connection| {
                connection.set_buffer_limit(Some(PARSER_BYTES))
            })
            .await
            .map_err(|_| Status::DENIED)?;
        check_deadline(deadline)?;
        let (_, connection) = io.get_ref();
        if !matches!(
            connection.handshake_kind(),
            Some(HandshakeKind::Full | HandshakeKind::FullWithHelloRetryRequest)
        ) || connection.server_name() != Some(SERVER_NAME)
        {
            return Err(Status::DENIED);
        }
        let row = enrollment_for_peer(&self.enrollments, connection.peer_certificates())?;
        let (audience, scope) = row.slot.http_identity();
        let credentials = ConnectionCredential(VerifiedHttp1Credential {
            audience,
            scope,
            valid_from: UNIX_EPOCH + row.window.start,
            expires_at: UNIX_EPOCH + row.window.end,
        });
        Ok(VerifiedHttp1Hop {
            io: TlsHttpIo(io),
            credentials,
        })
    }
}

impl AsyncRead for Http1Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check_time()?;
        let limit = dst.remaining().min(super::READ_CHUNK_BYTES);
        if limit > 0 {
            let n = ready!(self.stream.poll_read(cx, dst.initialize_unfilled_to(limit)))
                .map_err(|_| io::ErrorKind::ConnectionAborted)?;
            dst.advance(n);
        }
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for Http1Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Write::poll_write(self, cx, bytes)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Write::poll_flush(self, cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Write::poll_shutdown(self, cx)
    }
}

struct TlsHttpIo(TlsStream<Http1Stream>);
impl Read for TlsHttpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        mut dst: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        // rustls 可能已有解密数据；即便本次不碰 ManagedStream，仍先核同一个 D。
        self.0.get_ref().0.check_time()?;
        let mut data = [0; super::READ_CHUNK_BYTES];
        let limit = dst.remaining().min(data.len());
        if limit > 0 {
            let mut buf = ReadBuf::new(&mut data[..limit]);
            ready!(Pin::new(&mut self.0).poll_read(cx, &mut buf))?;
            dst.put_slice(buf.filled());
        }
        Poll::Ready(Ok(()))
    }
}
impl Write for TlsHttpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.get_ref().0.check_time()?;
        Pin::new(&mut self.0).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        self.0.get_ref().0.check_time()?;
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        self.0.get_ref().0.check_time()?;
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mac_mtls_rejects_missing_bad_or_unbounded_material_and_invalid_window() {
        assert!(matches!(
            Mtls::load(|_| Err(Status::DENIED)),
            Err(Status::DENIED)
        ));
        assert!(matches!(
            Mtls::load(|_| Ok("not-a-certificate".into())),
            Err(Status::DENIED)
        ));
        assert!(matches!(
            Mtls::load(|_| Ok("X".repeat(PEM_LIMIT + 1))),
            Err(Status::DENIED)
        ));
        for invalid in ["2:1", "1:1", "0:", "+1:2", "99999999999999:1", "1:2:3"] {
            assert!(Window::parse(invalid).is_err(), "accepted invalid interval");
        }
        let window = Window::parse("1:2").unwrap();
        assert!(window.contains(Duration::from_secs(1)));
        assert!(!window.contains(Duration::from_secs(2)));
    }

    #[test]
    fn mac_mtls_rejects_reused_leaf_across_audiences() {
        let enrollments = |last| {
            [1, 2, last].map(|i| Enrollment {
                fingerprint: [i; 32],
                slot: ApiSlot::App,
                window: Window::parse("1:2").unwrap(),
            })
        };
        assert!(!distinct(&enrollments(1)));
        assert!(distinct(&enrollments(3)));
    }

    #[test]
    fn enrollment_for_peer_uses_only_the_first_certificate() {
        let enrollments = [
            (b"app", ApiSlot::App),
            (b"3rd", ApiSlot::Third),
            (b"adm", ApiSlot::Admin),
        ]
        .map(|(leaf, slot)| Enrollment {
            fingerprint: Sha256::digest(leaf).into(),
            slot,
            window: Window::parse("1:2").unwrap(),
        });
        let enrolled = b"3rd".as_slice();
        let unregistered = b"unregistered".as_slice();
        let chain = [
            CertificateDer::from(enrolled),
            CertificateDer::from(unregistered),
        ];
        for peer in [&chain[..1], &chain[..]] {
            assert!(
                enrollment_for_peer(&enrollments, Some(peer))
                    .is_ok_and(|row| row.slot == ApiSlot::Third),
                "registered leaf must map to its slot with {} peer certificates",
                peer.len()
            );
        }
        let unregistered_first = [
            CertificateDer::from(unregistered),
            CertificateDer::from(enrolled),
        ];
        for peer in [Some(unregistered_first.as_slice()), Some(&[]), None] {
            assert!(matches!(
                enrollment_for_peer(&enrollments, peer),
                Err(Status::DENIED)
            ));
        }
    }
}
