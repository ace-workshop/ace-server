use super::*;
use std::{
    cell::{Cell, RefCell},
    future::{pending, ready},
    sync::Mutex,
    task::Waker,
};

// 只有单测可构造合成证明。这里不实现发行者、末跳协议或 SDK 流。
struct TestCredentials(Mutex<Option<VerifiedHttp1Credential>>);
impl Http1CredentialVerifier for TestCredentials {
    fn verify(
        &self,
        _: &HeaderMap,
        _: Instant,
    ) -> impl Future<Output = Option<VerifiedHttp1Credential>> + Send {
        ready(self.0.lock().unwrap().take())
    }
}

fn credential(audience: &'static str, scope: Scope) -> VerifiedHttp1Credential {
    let now = SystemTime::now();
    VerifiedHttp1Credential {
        audience,
        scope,
        valid_from: now - Duration::from_secs(60),
        expires_at: now + Duration::from_secs(60),
    }
}

struct MemoryIo<'a> {
    input: &'a [u8],
    output: &'a RefCell<Vec<u8>>,
    dropped: &'a Cell<bool>,
}
impl Read for MemoryIo<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut TaskContext<'_>,
        mut dst: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let n = self.input.len().min(dst.remaining()).min(256);
        if n == 0 && dst.remaining() != 0 {
            return Poll::Pending;
        }
        let (sent, rest) = self.input.split_at(n);
        dst.put_slice(sent);
        self.input = rest;
        Poll::Ready(Ok(()))
    }
}
impl Write for MemoryIo<'_> {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut TaskContext<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = bytes.len().min(32);
        self.output.borrow_mut().extend_from_slice(&bytes[..n]);
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
impl Drop for MemoryIo<'_> {
    fn drop(&mut self) {
        self.dropped.set(true);
    }
}

const GET: &[u8] = b"GET /p2/value HTTP/1.1\r\nHost: fixture\r\n\r\n";
const PUT: &[u8] =
    b"PUT /p2/value HTTP/1.1\r\nHost: fixture\r\nContent-Length: 4\r\n\r\n\x11\0\0\0";

fn exchange<F>(
    request: &[u8],
    slot: ApiSlot,
    proof: Option<VerifiedHttp1Credential>,
    status: u16,
    run: impl Fn(FixedRequest, Instant) -> F,
    deadline: Instant,
) -> Vec<u8>
where
    F: Future<Output = Result<Bytes, StatusCode>>,
{
    let output = RefCell::new(Vec::new());
    let dropped = Cell::new(false);
    let hop = VerifiedHttp1Hop {
        io: MemoryIo {
            input: request,
            output: &output,
            dropped: &dropped,
        },
        credentials: TestCredentials(Mutex::new(proof)),
    };
    {
        let mut task = pin!(serve(hop, slot, deadline, |_| {}, run));
        let mut cx = TaskContext::from_waker(Waker::noop());
        // MemoryIo 从不等待系统 I/O；Hyper 仍可在其单次 poll 预算用尽时让出。
        assert!((0..64).any(|_| task.as_mut().poll(&mut cx).is_ready()));
    }
    assert!(dropped.get());
    let output = output.into_inner();
    assert!(
        output.starts_with(format!("HTTP/1.1 {status} ").as_bytes()),
        "{:?}",
        String::from_utf8_lossy(&output)
    );
    output
}

#[test]
fn serve_checks_exact_audience_scope_validity_and_method_before_route() {
    let app = || credential("p2-app-read", Scope::Read);
    let third = || credential("p2-third-read", Scope::Read);
    let admin = || credential("p2-admin-write", Scope::Write);
    let auth_headers_only = b"GET /p2/value HTTP/1.1\r\nHost: fixture\r\nAuthorization: asserted\r\nX-Audience: p2-app-read\r\n\r\n";
    let mut expired = admin();
    expired.expires_at = SystemTime::now() - Duration::from_secs(1);
    let cases = [
        (ApiSlot::App, GET, Some(app()), 200),
        (ApiSlot::Third, GET, Some(third()), 200),
        (ApiSlot::Admin, PUT, Some(admin()), 200),
        (ApiSlot::Admin, PUT, Some(app()), 403),
        (ApiSlot::Third, GET, Some(app()), 403),
        (
            ApiSlot::Admin,
            PUT,
            Some(credential("p2-admin-write", Scope::Read)),
            403,
        ),
        (ApiSlot::Admin, PUT, Some(expired), 403),
        (ApiSlot::App, auth_headers_only.as_slice(), None, 403),
        (ApiSlot::App, PUT, Some(app()), 405),
        (ApiSlot::Admin, GET, Some(admin()), 405),
        (
            ApiSlot::App,
            b"GET /p2/value?key=other HTTP/1.1\r\n\r\n",
            Some(app()),
            404,
        ),
    ];
    let accepted = Instant::now();
    let deadline = accept_deadline(accepted, NonZeroU64::new(1000).unwrap());
    for (slot, req, proof, status) in cases {
        let calls = Cell::new(0);
        let out = exchange(
            req,
            slot,
            proof,
            status,
            |action, at| {
                assert_eq!(at, accepted + Duration::from_millis(1000));
                match action {
                    FixedRequest::Read => assert_ne!(slot.alias(), "a-admin"),
                    FixedRequest::Write(bytes) => {
                        assert_eq!(slot.alias(), "a-admin");
                        assert_eq!(&bytes[..], &[17, 0, 0, 0]);
                    }
                }
                calls.set(calls.get() + 1);
                ready(Ok(Bytes::from_static(b"local")))
            },
            deadline,
        );
        assert_eq!(calls.get(), usize::from(status == 200), "status {status}");
        assert_eq!(out.ends_with(b"\r\n\r\nlocal"), status == 200);
    }
}

#[test]
fn serve_bounds_headers_body_and_reply_and_does_not_reuse_connection() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let admin = || Some(credential("p2-admin-write", Scope::Write));
    let app = || Some(credential("p2-app-read", Scope::Read));
    let denied = |_, _| -> std::future::Ready<Result<Bytes, StatusCode>> {
        panic!("超界输入不能触发路由")
    };
    let mut many = b"GET /p2/value HTTP/1.1\r\n".to_vec();
    many.extend(b"x: y\r\n".repeat(MAX_HEADERS + 1));
    many.extend_from_slice(b"\r\n");
    exchange(&many, ApiSlot::App, app(), 431, denied, deadline);
    let long = format!(
        "GET /p2/value HTTP/1.1\r\nx: {}\r\n\r\n",
        "y".repeat(MAX_HEADER_BYTES)
    );
    exchange(long.as_bytes(), ApiSlot::App, app(), 431, denied, deadline);
    let declared = b"PUT /p2/value HTTP/1.1\r\nContent-Length: 1025\r\n\r\n";
    exchange(declared, ApiSlot::Admin, admin(), 413, denied, deadline);
    let chunked = format!(
        "PUT /p2/value HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n400\r\n{}\r\n1\r\nx\r\n0\r\n\r\n",
        "x".repeat(MAX_BODY_BYTES)
    );
    exchange(
        chunked.as_bytes(),
        ApiSlot::Admin,
        admin(),
        413,
        denied,
        deadline,
    );

    let calls = Cell::new(0);
    let out = exchange(
        &[GET, GET].concat(),
        ApiSlot::App,
        app(),
        502,
        |_, _| {
            calls.set(calls.get() + 1);
            ready(Ok(Bytes::from(vec![0; MAX_REPLY_BYTES + 1])))
        },
        deadline,
    );
    assert_eq!(calls.get(), 1);
    assert!(out.ends_with(b"\r\n\r\n"));
    assert_eq!(out.windows(8).filter(|w| *w == b"HTTP/1.1").count(), 1);
}

#[test]
fn drive_until_preserves_accept_time_and_drops_slow_or_cancelled_connection() {
    let accepted = Instant::now();
    let at = accept_deadline(accepted, NonZeroU64::new(9000).unwrap());
    assert_eq!(at, accepted + Duration::from_millis(5000));
    let registered = at - Duration::from_micros(1100);
    assert_eq!(remaining_ms(at, registered), Ok(1));
    // 取宿主最早可能的 TimerSet 起算点，不凭空投递 Ready。
    let timer_at =
        registered + Duration::from_millis(connection_timer_delay_ms(at, registered).unwrap());
    let now = Cell::new(registered);

    let output = RefCell::new(Vec::new());
    let dropped = Cell::new(false);
    let io = |input| MemoryIo {
        input,
        output: &output,
        dropped: &dropped,
    };
    let mut cx = TaskContext::from_waker(Waker::noop());
    let run = |_, _| -> std::future::Pending<Result<Bytes, StatusCode>> {
        panic!("首 poll 已到期或尚未读完头，不能触发路由")
    };
    let hop = |io| VerifiedHttp1Hop {
        io,
        credentials: TestCredentials(Mutex::new(Some(credential("p2-app-read", Scope::Read)))),
    };
    let short_deadline = accept_deadline(accepted, NonZeroU64::new(1000).unwrap());
    assert_eq!(short_deadline, accepted + Duration::from_millis(1000));
    assert_eq!(
        pin!(drive_until(
            short_deadline,
            || short_deadline,
            pending(),
            serve(hop(io(GET)), ApiSlot::App, short_deadline, |_| {}, run)
        ))
        .poll(&mut cx),
        Poll::Ready(Err(Status::TIMEOUT))
    );
    assert!(dropped.replace(false));
    let expiry = poll_fn(|_| {
        if now.get() >= timer_at {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    });
    let mut task = pin!(drive_until(
        at,
        || now.get(),
        expiry,
        serve(hop(io(b"GET /p2/value")), ApiSlot::App, at, |_| {}, run)
    ));
    assert!(task.as_mut().poll(&mut cx).is_pending());
    assert!(!dropped.get());
    now.set(at - Duration::from_micros(100));
    assert_eq!(remaining_ms(at, now.get()), Err(Status::TIMEOUT));
    assert!(
        task.as_mut().poll(&mut cx).is_pending(),
        "慢头连接在原截止前不能被 timer 撤回"
    );
    assert!(!dropped.get());
    assert_eq!(timer_at, at + Duration::from_micros(900));
    now.set(timer_at);
    assert_eq!(
        task.as_mut().poll(&mut cx),
        Poll::Ready(Err(Status::TIMEOUT))
    );
    assert!(dropped.replace(false));
    assert!(output.borrow().is_empty());

    for (micros, timer_ms, rpc_ms) in [
        (1000, Ok(1), Ok(1)),
        (999, Ok(1), Err(Status::TIMEOUT)),
        (0, Err(Status::TIMEOUT), Err(Status::TIMEOUT)),
    ] {
        let now = at - Duration::from_micros(micros);
        assert_eq!(connection_timer_delay_ms(at, now), timer_ms);
        assert_eq!(remaining_ms(at, now), rpc_ms);
    }

    let action = Cell::new(false);
    {
        let task = drive_until(
            at,
            Instant::now,
            pending(),
            serve(
                hop(io(GET)),
                ApiSlot::App,
                at,
                |_| {},
                |_, deadline| {
                    assert_eq!(deadline, at);
                    action.set(true);
                    pending::<Result<Bytes, StatusCode>>()
                },
            ),
        );
        let mut task = pin!(task);
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert!(action.get() && !dropped.get());
    }
    assert!(dropped.get());
    assert!(output.borrow().is_empty());
}
