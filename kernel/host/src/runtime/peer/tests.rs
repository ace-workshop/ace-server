use super::*;
use crate::runtime::tests as probe;
use ace_net_proto::{Call, Frame, Message as Kind, NodeEntry, Route, RpcError};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
};

const WORD: u64 = 64; // runtime fixture 的原生期限／业务余量观察命令。
const BUDGET: u64 = 2000;
const SHORT: u64 = 250;
const HELD_MS: u64 = 100;
const WAIT: Duration = Duration::from_secs(5);
pub(super) static HOLD_WRITE: AtomicBool = AtomicBool::new(false);
pub(super) static WATCH_READ: AtomicBool = AtomicBool::new(false);
pub(super) static HOLD_REPLY: AtomicBool = AtomicBool::new(false);
pub(super) static RESUME_REPLY: Notify = Notify::const_new();

fn submit(
    c: &Arc<Core>,
    from: u64,
    target: ServiceAddress,
    wire: WireContract,
    budget: u64,
) -> (u64, u64, Instant) {
    let id = c
        .invoke(
            from,
            HostOp::Request(Outbound {
                destination: target.bits(),
                wire,
                body: Body {
                    representation: Representation::Bytes,
                    bytes: WORD.to_le_bytes().as_slice().into(),
                },
                entry: Entry::Service,
                timeout_ms: budget,
                reply: ReplyBudget {
                    representation: Representation::Bytes,
                    ceiling: 8,
                },
            }),
            &mut RNone,
        )
        .unwrap()
        .value;
    let s = lock(&c.state);
    let (&token, p) = s.pending.iter().find(|(_, p)| {
        matches!(p.caller, rpc::Caller::Actor { key, id: n } if (key, n) == (from, id))
    }).unwrap();
    assert!(matches!(p.stage, rpc::Stage::Open));
    (id, token, p.deadline)
}

// 先确认实际阶段已暂停，再沿本机时钟推进到规定时点；不靠调度竞争造窗口。
fn spend(node: &Node, until: Instant) {
    node.rt
        .as_ref()
        .unwrap()
        .block_on(async { tokio::time::sleep_until(until).await });
}

fn connect(node: &Node, owner: u64, listen: TcpListener) -> (ResourceHandle, TcpStream) {
    let c = &node.core;
    let addr = listen.local_addr().unwrap().to_string();
    let result = c
        .invoke(
            owner,
            HostOp::PeerConnect(addr.as_str().into(), 2),
            &mut RNone,
        )
        .unwrap();
    let h = ResourceHandle {
        id: result.value,
        generation: result.generation,
    };
    let mut peer = node.rt.as_ref().unwrap().block_on(async {
        listen.set_nonblocking(true).unwrap();
        let listen = tokio::net::TcpListener::from_std(listen).unwrap();
        let (stream, _) = tokio::time::timeout(WAIT, listen.accept())
            .await
            .unwrap()
            .unwrap();
        stream.into_std().unwrap()
    });
    peer.set_nonblocking(false).unwrap();
    peer.set_read_timeout(Some(WAIT)).unwrap();
    peer.set_write_timeout(Some(WAIT)).unwrap();
    peer.set_nodelay(true).unwrap();
    let mut hello = [0; 36];
    peer.read_exact(&mut hello).unwrap();
    let hello = PeerHello::decode(&hello).unwrap();
    assert_eq!(hello.node.get(), c.node);
    let remote = PeerHello {
        node: 2.try_into().unwrap(),
        boot: NonZeroU64::MIN,
        ..hello
    };
    peer.write_all(&remote.encode().unwrap()).unwrap();
    probe::until("本代 PeerHello 已核对", || {
        lock(&c.state).peers.link(h).unwrap().hello == Some(remote)
    });
    let admit = || {
        c.invoke(owner, HostOp::PeerAdmit(h, 2, 1), &mut RNone)
            .map(|_| ())
    };
    assert_eq!(admit(), Err(Status::BUSY));
    probe::until("原身份水位保存完成", || {
        lock(&c.state).peers.saving.is_none()
    });
    admit().unwrap();
    peer.write_all(&PeerReady.encode()).unwrap();
    let mut ready = [0; 8];
    peer.read_exact(&mut ready).unwrap();
    PeerReady::decode(&ready).unwrap();
    probe::until("本代数据就绪", || {
        lock(&c.state).peers.link(h).unwrap().active()
    });
    eprintln!(
        "deadline peer-ready local={} remote={} link={}:{} owner={owner}",
        peer.peer_addr().unwrap(),
        peer.local_addr().unwrap(),
        h.id,
        h.generation
    );
    (h, peer)
}

fn routed(c: &Core, route: Route, wire: WireContract, message: Kind, word: Option<u64>) -> Vec<u8> {
    let body = word.map(u64::to_le_bytes);
    let frame = NodeFrame::Routed(
        route,
        Frame {
            wire: contract(wire),
            message,
            body: body.as_ref().map_or(&[], |b| b.as_slice()),
        },
    );
    let mut bytes = vec![0; 140];
    let n = frame.encode_into(&mut bytes, c.limits()).unwrap();
    bytes.truncate(n);
    bytes
}

fn read_frame(c: &Core, peer: &mut TcpStream, head_len: usize) -> Vec<u8> {
    let mut frame = vec![0; head_len];
    peer.read_exact(&mut frame).unwrap();
    let (_, head) = NodeFrame::inspect(&frame, c.limits()).unwrap();
    frame.resize(head.frame_len, 0);
    peer.read_exact(&mut frame[head_len..]).unwrap();
    frame
}

#[test]
#[ignore = "tools/smoke-abi.sh 单独装载 release caller/echo 实库并使用自有 OS 回环"]
fn rpc_deadlines_on_local_and_peer() {
    probe::start_trace();
    let libs = PathBuf::from(std::env::var_os("ACE_RUNTIME_LIBS").unwrap());
    let work = tempfile::tempdir().unwrap();
    let config = work.path().join("manifest.toml");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = listener.local_addr().unwrap();
    let text = include_str!("../../../../../tests/fixtures/runtime.toml")
        .replace("timer-init", "plain")
        .replace("mode = \"dependency\"", "grants = { peer_control = true }\nmode = 'deadline-sender'")
        .replace("mode = \"\"", "guard_create_reply = true\nmode = 'guarded-owner'")
        .replace("[budgets]", &format!("[peers]\nadvertised = '{endpoint}'\nallow = [{{ ip='127.0.0.1', nodes=[1,2], ports=[{},{}] }}]\n[budgets]", endpoint.port(), endpoint.port()));
    std::fs::write(&config, &text).unwrap();
    let m = Manifest::read(&config).unwrap();
    let identity = work.path().join("identity");
    crate::identity::provision_new(&identity, m.node).unwrap();
    eprintln!(
        "deadline host-test={} pid={} libs={} synthetic peer fixture manifest:\n{text}",
        std::env::current_exe().unwrap().display(),
        std::process::id(),
        libs.display()
    );
    // SAFETY: 仅装载 smoke 本次构建的两份受信的独立夹具库。
    let registry = unsafe { Implementations::load_startup(&m.library_paths(&libs)) }.unwrap();
    let wire = registry.original_table("test.echo").descriptor.methods[0].wire;
    let mut node = Node::start(&m, registry, &identity).unwrap();
    let c = &node.core;
    let echo = node.resolve("echo").unwrap();
    let caller = node.resolve("caller").unwrap();
    let (receiver, sender) = {
        let s = lock(&c.state);
        (s.key(echo.bits()).unwrap(), s.key(caller.bits()).unwrap())
    };
    let native = || {
        probe::logged(receiver, "deadline-native ")
            .iter()
            .map(|x| x.parse::<u64>().unwrap())
            .collect::<Vec<_>>()
    };
    let handled = || probe::logged(receiver, "deadline-handler 64 ");
    let completed =
        |id, e: Status| probe::count(sender, &format!("deadline-completion {id} {}", e.0));
    probe::hold_idle(c, receiver);
    let (local_id, _, deadline) = submit(c, sender, echo, wire, BUDGET);
    spend(&node, deadline - Duration::from_millis(BUDGET - HELD_MS));
    probe::release("wait-gap");
    probe::until("本地调用完成并消费", || {
        node.usage() == (3, 0, 0) && completed(local_id, Status::OK) == 1
    });
    let seen = native();
    assert_eq!(seen.len(), 1);
    let left = handled()[0].parse::<u64>().unwrap();
    eprintln!(
        "local request budget={BUDGET} held>={HELD_MS} native={} sdk={left}",
        seen[0]
    );
    assert!(
        (1..=BUDGET - HELD_MS).contains(&seen[0]),
        "本地投递必须扣原 pending 排队时间"
    );
    assert!((1..=seen[0]).contains(&left));

    let (link, mut peer) = connect(&node, sender, listener);
    let remote = ServiceAddress::try_from((2u64 << 48) + 1).unwrap();
    HOLD_WRITE.store(true, Ordering::Relaxed);
    let (first, first_token, first_at) = submit(c, sender, remote, wire, BUDGET);
    probe::until("原队首尚无字节写出", || {
        probe::count(link.id, "deadline-peer-write") == 1
    });
    let (expired, _, expired_at) = submit(c, sender, remote, wire, SHORT);
    let (next, next_token, next_at) = submit(c, sender, remote, wire, BUDGET);
    assert_eq!(
        lock(&c.state).peers.link(link).unwrap().queued_bytes,
        3 * 140
    );
    spend(
        &node,
        expired_at.max(first_at.max(next_at) - Duration::from_millis(BUDGET - HELD_MS)),
    );
    probe::release("deadline-peer-write");
    for token in [first_token, next_token] {
        let bytes = read_frame(c, &mut peer, 132);
        let NodeFrame::Routed(route, frame) = NodeFrame::decode(&bytes, c.limits()).unwrap() else {
            panic!("非路由数据")
        };
        let Kind::Request(call) = frame.message else {
            panic!("非请求")
        };
        assert_eq!(
            (route.source, route.destination, route.entry),
            (caller, remote, NodeEntry::Service)
        );
        assert_eq!(
            (
                call.session.get(),
                call.max_response_bytes,
                frame.wire,
                frame.body
            ),
            (token, 8, contract(wire), WORD.to_le_bytes().as_slice())
        );
        assert!((1..=BUDGET - HELD_MS).contains(&call.timeout_ms.get()));
        eprintln!(
            "peer egress session={token} budget={BUDGET} wire={} original body retained",
            call.timeout_ms
        );
        peer.write_all(&routed(
            c,
            Route {
                source: remote,
                destination: caller,
                entry: NodeEntry::Service,
            },
            wire,
            Kind::Response {
                session: call.session,
                error: None,
            },
            Some(WORD),
        ))
        .unwrap();
    }
    probe::until("同代写出两份且过期一份只完成一次", || {
        let s = lock(&c.state);
        s.peers
            .link(link)
            .is_ok_and(|l| l.active() && l.out.is_empty() && l.queued_bytes == 0)
            && s.pending.is_empty()
            && s.actors[&sender].budget.used() == 0
            && completed(expired, Status::TIMEOUT) == 1
            && completed(first, Status::OK) == 1
            && completed(next, Status::OK) == 1
    });

    let request = |target, session: u64, ms: u64, word| {
        routed(
            c,
            Route {
                source: remote,
                destination: target,
                entry: NodeEntry::Service,
            },
            wire,
            Kind::Request(Call {
                session: session.try_into().unwrap(),
                timeout_ms: ms.try_into().unwrap(),
                max_response_bytes: 8,
            }),
            Some(word),
        )
    };
    let response = |peer: &mut TcpStream, target, session| {
        let bytes = read_frame(c, peer, 120);
        let NodeFrame::Routed(route, frame) = NodeFrame::decode(&bytes, c.limits()).unwrap() else {
            panic!("非回复路由")
        };
        assert_eq!(
            (route.source, route.destination, frame.wire),
            (target, remote, contract(wire))
        );
        let Kind::Response {
            session: got,
            error,
        } = frame.message
        else {
            panic!("非终态")
        };
        assert_eq!(got.get(), session);
        error.map_or_else(
            || Ok(u64::from_le_bytes(frame.body.try_into().unwrap())),
            Err,
        )
    };

    WATCH_READ.store(true, Ordering::Relaxed);
    let input = request(echo, 1, BUDGET, WORD);
    peer.write_all(&input[..1]).unwrap();
    probe::until("确实读到第一字节", || {
        probe::count(link.id, "deadline-peer-first-byte") == 1
    });
    spend(&node, Instant::now() + Duration::from_millis(HELD_MS));
    peer.write_all(&input[1..]).unwrap();
    let sdk = response(&mut peer, echo, 1).unwrap();
    let seen = native();
    assert_eq!(seen.len(), 2);
    assert!((1..=BUDGET - HELD_MS).contains(&seen[1]));
    assert!((1..=seen[1]).contains(&sdk));
    eprintln!(
        "peer ingress session=1 first-byte held>={HELD_MS} budget={BUDGET} native={} sdk={sdk}",
        seen[1]
    );

    WATCH_READ.store(true, Ordering::Relaxed);
    let input = request(echo, 2, SHORT, WORD);
    peer.write_all(&input[..132]).unwrap();
    probe::until("包头已预检，尚无包体", || {
        probe::count(link.id, "deadline-peer-header") == 2
    });
    spend(&node, Instant::now() + Duration::from_millis(SHORT));
    peer.write_all(&input[132..]).unwrap();
    assert_eq!(response(&mut peer, echo, 2), Err(RpcError::Timeout));
    assert_eq!(native().len(), 2, "入站过期不能进 native 接纳");

    peer.write_all(&request(echo, 3, SHORT, 65)).unwrap();
    probe::until("SDK 已接纳但首 poll 未发生", || {
        probe::count(receiver, "deadline-accepted-held") == 1
    });
    spend(&node, Instant::now() + Duration::from_millis(SHORT));
    probe::release("deadline-accepted-held");
    assert_eq!(response(&mut peer, echo, 3), Err(RpcError::Timeout));
    peer.write_all(&request(echo, 4, BUDGET, WORD)).unwrap();
    assert!(
        response(&mut peer, echo, 4).unwrap() > 0,
        "同代下一请求仍过原业务路径"
    );
    assert!(
        probe::logged(receiver, "deadline-handler 65 ").is_empty(),
        "晚 poll 不能重开 SDK 接纳预算"
    );
    eprintln!(
        "peer ingress sessions=2/3 Timeout (body held / SDK accepted then late poll); session=4 completes on original generation"
    );

    let port = node.reply_port(2, 1, 8).unwrap();
    port.request(InboundCall {
        source: remote,
        destination: caller,
        session: 1,
        wire,
        bytes: &66u64.to_le_bytes(),
        max_response_bytes: 8,
        timeout_ms: BUDGET,
    })
    .unwrap();
    let r = port.recv(WAIT).unwrap();
    assert_eq!(r.session, 1);
    assert!((1..=1000).contains(&u64::from_le_bytes(
        r.body.unwrap().as_ref().try_into().unwrap()
    )));
    assert_eq!(probe::logged(sender, "deadline-downstream ").len(), 1);

    // 只暂停本代实际写侧，读侧继续接纳。先用真回复占满原出口，不伪造 Busy。
    let guard = node.resolve("handoff").unwrap();
    let owner = lock(&c.state).key(guard.bits()).unwrap();
    HOLD_REPLY.store(true, Ordering::Relaxed);
    let fill = 5..=5 + OUT as u64;
    for (count, session) in fill.clone().enumerate() {
        peer.write_all(&request(guard, session, BUDGET, 0)).unwrap();
        probe::until("原 peer 已接纳一份正回复", || {
            probe::count(owner, "guard-local-reply") == count + 1
        });
        if count == 0 {
            probe::until("首个已接纳回复的实际写前屏障", || {
                probe::count(link.id, "guard-peer-output-held") == 1
            });
        }
    }
    let confirm = *fill.end() + 1;
    peer.write_all(&request(guard, confirm, BUDGET, 2)).unwrap();
    probe::until("真 peer 出口暂拒原正回复", || {
        probe::count(owner, "reply-busy") == 1
    });
    let retained = node.resolve("guard-child").unwrap();
    {
        let s = lock(&c.state);
        let child = s.key(retained.bits()).unwrap();
        assert_eq!(s.actors[&child].delivery.unwrap().owner, owner);
    }
    RESUME_REPLY.notify_one();
    for session in fill {
        assert_eq!(response(&mut peer, guard, session), Ok(0));
    }
    assert_eq!(response(&mut peer, guard, confirm), Ok(retained.bits()));
    {
        let s = lock(&c.state);
        let child = s.key(retained.bits()).unwrap();
        assert!(s.actors[&child].delivery.is_none());
    }
    peer.write_all(&request(guard, confirm + 1, BUDGET, 5))
        .unwrap();
    probe::until("本代 peer 的另一个子已认领但未移交", || {
        probe::count(owner, "guard-claimed") == 2
    });
    let undelivered = node.resolve("child").unwrap();
    drop(peer);
    probe::until("断链只回收该 peer 原未交付子", || {
        let s = lock(&c.state);
        !s.ports.contains_key(&link.id) && !s.aliases.contains_key("child")
    });
    assert_eq!(node.resolve("guard-child"), Some(retained));
    assert_eq!(node.resolve("handoff"), Some(guard));
    eprintln!(
        "peer guard generation={} Busy retained owner; original reply accepted child={retained:?}; disconnect reclaimed {undelivered:?} only",
        link.generation
    );
    node.stop(retained).unwrap();
    probe::until("原 token 和字节凭证归零", || {
        node.usage() == (3, 0, 0)
    });
    node.finish().unwrap();
    assert_eq!(node.usage(), (0, 0, 0));
}
