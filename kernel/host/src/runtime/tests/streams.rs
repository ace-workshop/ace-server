//! 实际装库，在同一监听／拨出端点核 socket 关闭、驱动收尾和下一代接纳。
use super::*;
use crate::loader::{UNAVAILABLE, inspection_args};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    net::{Shutdown as Half, TcpListener, TcpStream},
    os::unix::fs::PermissionsExt,
};

fn tables(registry: &Implementations, path: &Path) {
    extern "C" fn not_called(_: u64, _: StreamOp<'_>) -> StreamResult {
        CALLS.fetch_add(1, Ordering::Relaxed);
        StreamResult::status(Status::NOT_READY)
    }
    static CALLS: AtomicU64 = AtomicU64::new(0);
    const TABLE: StreamApi = StreamApi {
        size: size_of::<StreamApi>() as u32,
        version: STREAM_API_V1,
        invoke: not_called,
    };
    static PRESENT: HostApi = HostApi {
        streams: RSome(&TABLE),
        ..UNAVAILABLE
    };
    static WRONG: HostApi = HostApi {
        streams: RSome(&StreamApi {
            version: STREAM_API_V1 + 1,
            ..TABLE
        }),
        ..UNAVAILABLE
    };
    static SHORT: HostApi = HostApi {
        streams: RSome(&StreamApi { size: 8, ..TABLE }),
        ..UNAVAILABLE
    };
    let (d, _writer) = startup_input::input(path, "echo");
    let mut args = inspection_args(*SOURCE, 1, b"mode='case-sink'");
    args.limits.task_slots = 2.try_into().unwrap();
    for (host, n, expected) in [
        (&UNAVAILABLE, 0, Status::OK),
        (&UNAVAILABLE, 1, Status::NOT_READY),
        (&PRESENT, 1, Status::OK),
        (&SHORT, 0, Status::PROTOCOL),
        (&WRONG, 1, Status::PROTOCOL),
    ] {
        args.host = host;
        args.limits.stream_tasks = n;
        assert_eq!(
            registry
                .create("test.echo", args, IngressGrants::default())
                .err()
                .unwrap_or(Status::OK),
            expected
        );
        assert_eq!(
            registry
                .create_with_startup_input(
                    "test.echo",
                    args,
                    IngressGrants::default(),
                    &d.inputs["echo"]
                )
                .err()
                .unwrap_or(Status::OK),
            expected
        );
        if expected != Status::OK {
            let mut raw = std::ptr::null_mut();
            assert_eq!(
                (registry.original_table("test.echo").create)(args, &mut raw),
                expected
            );
            assert!(raw.is_null());
        }
    }
    assert_eq!(CALLS.load(Ordering::Relaxed), 0);
    eprintln!(
        "ordinary and selected startup constructor: absent/0 OK, absent/1 NotReady, matching/1 OK, short or wrong Protocol; direct SDK rejection leaves null; stream invocations=0"
    );
}
fn bounded(stream: TcpStream) -> TcpStream {
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream.set_write_timeout(Some(WAIT)).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
}
#[test]
#[ignore = "tools/smoke-abi.sh 单独装载 release echo/caller 的原始流场景"]
fn raw_tcp_real_actors() {
    start_trace();
    let libs = PathBuf::from(std::env::var_os("ACE_RUNTIME_LIBS").unwrap());
    let temp = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let remote = TcpListener::bind("127.0.0.1:0").unwrap();
    let text = include_str!("../../../../../tests/fixtures/runtime.toml")
        .split_once('\n').unwrap().1
        .replace("control_slots = 4","control_slots = 4\nnet_frame_bytes = 128\nnet_connections = 4\nnet_listeners = 3")
        .replace("mode = \"timer-init\"", "streams = [{slot=1,direction='listen',address='127.0.0.1:0',connections=1}]\nmode = 'stream-listen'")
        .replace("mode = \"dependency\"", &format!("streams = [{{slot=1,direction='dial',address='{}',connections=1}}]\nmode = 'dependency'",remote.local_addr().unwrap()))
        .replace("mode = \"\"", "mode = 'stream-publish-barrier'");
    let config = temp.path().join("node.toml");
    std::fs::write(&config, &text).unwrap();
    let m = Manifest::read(&config).unwrap();
    let exe = std::env::current_exe().unwrap();
    eprintln!(
        "stream host-test={} pid={} sha256={:x} libs={} manifest:\n{text}",
        exe.display(),
        std::process::id(),
        Sha256::digest(std::fs::read(&exe).unwrap()),
        libs.display()
    );
    // SAFETY: 只装载本次正式门建立并核摘要的两份受信、可迁移的本地夹具库。
    let registry = unsafe { Implementations::load_startup(&m.library_paths(&libs)) }.unwrap();
    tables(&registry, &temp.path().join("table"));
    let wire = registry.original_table("test.echo").descriptor.methods[0].wire;
    let identity = temp.path().join("identity");
    crate::identity::provision_new(&identity, m.node).unwrap();
    let mut node = Node::new(&m, registry, &identity, Shutdown::new(&m).unwrap()).unwrap();
    let core = node.core.clone();
    let startup = thread::spawn(move || {
        node.start_manifest(&m, None).unwrap();
        node.started = true;
        node
    });
    until("最后一个清单 Start 尚未返回", || {
        count(0, "hold-callback") == 1
    });
    let key = lock(&core.state).aliases["echo"];
    until("原槽接纳等待整节点发布", || {
        count(key, "stream-await-publish") != 0
    });
    let endpoint = listener_endpoint(key, "stream-listen", Transport::Tcp);
    let mut old_client = bounded(TcpStream::connect_timeout(&endpoint, WAIT).unwrap());
    assert!(!lock(&core.state).published);
    assert_eq!(count(key, "stream-old-read-pending"), 0);
    release("hold-callback");
    let mut node = startup.join().unwrap();
    let echo = node.resolve("echo").unwrap();
    let caller = node.resolve("caller").unwrap();
    let port = node.reply_port(2, 4, 32).unwrap();
    until("首代连接已进协议读等待", || {
        count(key, "stream-old-read-pending") == 1
    });
    let ordinary = node.resolve("handoff").unwrap();
    let caller_key = lock(&core.state).key(caller.bits()).unwrap();
    let handoff_key = lock(&core.state).key(ordinary.bits()).unwrap();
    let ledger = || {
        let s = lock(&core.state);
        (s.net.listener_count(), s.net.occupied())
    };
    let handles = |owner| lock(&core.state).net.streams.connection_handles(owner);
    let cleanup_open = |owner| {
        lock(&core.state).pending.values().any(|p| {
            p.callee == handoff_key
                && matches!(p.stage, rpc::Stage::Open)
                && matches!(p.caller,rpc::Caller::Actor{key,..} if key==owner)
        })
    };
    let initial = ledger();
    assert_eq!(initial, (1, 2));
    eprintln!("both owners live: actual listener/connection reservations {initial:?}");
    let [old]: [_; 1] = handles(key).try_into().unwrap();
    assert_eq!(call(&port, ordinary, wire, 60), Ok(60));
    let child = ServiceAddress::try_from(call(&port, caller, wire, 20).unwrap()).unwrap();
    assert_eq!(call(&port, child, wire, 60), Ok(60));
    eprintln!(
        "ordinary manifest {ordinary:?} and actual claimed child {child:?}: managed stream requests and raw Actor entry denied; no protocol delivered"
    );
    assert_eq!(call(&port, caller, wire, 61), Ok(61));
    let (socket, _) = remote.accept().unwrap();
    let mut peer = bounded(socket);
    let mut first = [0; 10];
    peer.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"raw-dial\0\xff");
    assert_eq!(call(&port, caller, wire, 62), Ok(u64::from(Status::BUSY.0)));
    peer.write_all(b"a\0\xffz").unwrap();
    peer.shutdown(Half::Write).unwrap();
    let mut answer = [0; 4];
    peer.read_exact(&mut answer).unwrap();
    assert_eq!(&answer, b"a\0\xffz");
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    until("拨出的流已显式关闭", || {
        count(0, "stream-dial-eof-close") == 1
    });
    eprintln!(
        "outbound actual peer read {first:02x?}; peer FIN, plugin read 4 bytes and EOF, peer received echo {answer:02x?} then EOF; concurrent dial Busy"
    );
    until("拨出协议在关流后实际等原收尾 RPC", || {
        count(handoff_key, "holding-word") == 1 && cleanup_open(caller_key)
    });
    assert!(handles(caller_key).is_empty());
    assert_eq!(call(&port, caller, wire, 62), Ok(u64::from(Status::BUSY.0)));
    assert!(handles(caller_key).is_empty());
    eprintln!(
        "dial owner={caller_key} closed socket, cleanup RPC Open; second dial Busy, no remaining dial handle"
    );
    assert_eq!(call(&port, ordinary, wire, 11), Ok(11));
    until("原拨出协议收尾", || {
        count(caller_key, "stream-dial-driver-finished") == 1
    });
    node.stop(caller).unwrap();
    let after_caller = ledger();
    assert_eq!(after_caller, (1, 1));
    eprintln!("after dial owner stop: actual listener/connection reservations {after_caller:?}");

    old_client.write_all(b"o").unwrap();
    let mut ack = [0];
    old_client.read_exact(&mut ack).unwrap();
    assert_eq!(ack, *b"O");
    assert_eq!(old_client.read(&mut ack).unwrap(), 0);
    until(
        "原入站 socket 已关，旧协议仍等有期限的收尾",
        || count(handoff_key, "holding-word") == 2 && cleanup_open(key),
    );
    let mut client = bounded(TcpStream::connect_timeout(&endpoint, WAIT).unwrap());
    let next = send(&port, echo, wire, 63).unwrap();
    until(
        "第二份 OS 连接已排入 backlog，本次接纳 Future 实际 Pending",
        || count(key, "stream-next-accept-pending") == 1,
    );
    assert!(handles(key).is_empty() && cleanup_open(key));
    assert_eq!(count(key, "stream-read-pending"), 0);
    eprintln!(
        "listen owner={key} old={old:?}: peer checked O and EOF; cleanup Open, second TCP connect succeeded, accept Pending, no live stream handle or second protocol delivery"
    );
    let release = send(&port, ordinary, wire, 11).unwrap();
    read_replies(&port, [(next, Ok(63)), (release, Ok(11))]);
    until("下一代保有驱动并真正等首字节", || {
        count(key, "stream-read-pending") == 1
    });
    {
        let t = lock(&PROBE.get().unwrap().0);
        let at = |tag: &str| {
            t.events
                .iter()
                .position(|(owner, l, _)| *owner == key && l == tag)
                .unwrap()
        };
        assert!(
            at("stream-next-accept-pending") < at("stream-old-driver-finished")
                && at("stream-old-driver-finished") < at("stream-read-pending")
        );
    }
    let [current]: [_; 1] = handles(key).try_into().unwrap();
    assert_ne!(old.id, current.id);
    assert_ne!(old.generation, current.generation);
    eprintln!(
        "original cleanup RPC completed; same owner={key} new={current:?}, second accept returned with protocol registered and now waiting for client bytes"
    );
    let held = send(&port, echo, wire, 10).unwrap();
    until("唯一普通槽被合法业务占用", || {
        count(key, "pending") == 1
    });
    assert_eq!(call(&port, echo, wire, 19), Err(Status::BUSY));
    assert!(!lock(&core.state).actors[&key].net_capacity);
    let data: [u8; 300] = std::array::from_fn(|i| (i as u8) ^ 0xa5);
    client.write_all(&data).unwrap();
    let mut got = [0; 300];
    client.read_exact(&mut got).unwrap();
    assert!(got.iter().eq(data.iter().rev()));
    assert_eq!(client.read(&mut [0]).unwrap(), 0);
    client.write_all(&[0xa3]).unwrap();
    // 不把预算 Pending 当作底层 socket 就绪等待。只在 a3 之后沿本 owner 和本代取打点；
    // idle 还要在真实 socket poll 之后，保证本轮 Pending 已返回插件才请求正式停止。
    let budget = format!("stream-read-budget {}:{}", current.id, current.generation);
    let waiting = format!(
        "stream-read-socket-pending {}:{}",
        current.id, current.generation
    );
    let read_sequence = || {
        let t = lock(&PROBE.get().unwrap().0);
        let mut events = t
            .events
            .iter()
            .enumerate()
            .filter(|(_, (k, _, _))| *k == key);
        let (a, _) = events.find(|(_, (_, l, _))| {
            l.starts_with("stream-raw-300 ") && l.ends_with("half-close-read=a3")
        })?;
        let (b, _) = events.find(|(_, (_, l, _))| *l == budget)?;
        let (c, _) = events.find(|(_, (_, l, _))| l == "stream-cancel-pending")?;
        let (d, _) = events.find(|(_, (_, l, _))| *l == waiting)?;
        let (e, _) = events.find(|(_, (_, l, _))| l == "idle")?;
        Some([a, b, c, d, e])
    };
    until(
        "同代读在预算自唤醒后重试真实 socket 仍 Pending 并已让出",
        || read_sequence().is_some(),
    );
    let indices = read_sequence().unwrap();
    let rows = {
        let t = lock(&PROBE.get().unwrap().0);
        indices.map(|n| (n, t.events[n].clone()))
    };
    for (n, (owner, event, thread)) in rows {
        eprintln!("stream-trace index={n} owner={owner} thread={thread:?} {event}");
    }
    assert_eq!(count(key, "stream-driver-drop"), 0);
    {
        let s = lock(&core.state);
        assert!(s.pending.values().any(|p| p.callee == key
            && matches!(p.stage, rpc::Stage::Open)
            && matches!(p.caller,rpc::Caller::Port{session,..} if session==held)));
    }
    let start = std::time::Instant::now();
    node.finish().unwrap();
    let elapsed = start.elapsed();
    for mark in ["stream-driver-drop", "cancel", "destroy"] {
        assert_eq!(count(key, mark), 1);
    }
    let events = lock(&PROBE.get().unwrap().0).events.clone();
    let pos = |m: &str| {
        events
            .iter()
            .position(|(k, l, _)| *k == key && l == m)
            .unwrap()
    };
    assert!(pos("stream-driver-drop") < pos("cancel") && pos("cancel") < pos("destroy"));
    assert_eq!(node.usage(), (0, 0, 0));
    assert!(lock(&core.state).net.streams.reclaimed());
    let final_ledger = ledger();
    assert_eq!(final_ledger, (0, 0));
    eprintln!(
        "inbound client checked 300 reversed raw bytes and FIN, then sent a3 on the same socket; normal RPC Busy and original call still Open at shutdown; stream Future drop < cancel hook < destroy once; observed listener/connection reservations {initial:?} -> {after_caller:?} -> {final_ledger:?}, shutdown={elapsed:?}"
    );
}
