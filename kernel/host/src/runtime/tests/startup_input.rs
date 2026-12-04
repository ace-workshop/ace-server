//! 同一实库的普通入口、无回落失败及真实同步构造的所有权屏障。
use super::*;
use std::{
    fs::File,
    io::{PipeWriter, Write},
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::fs::PermissionsExt,
    },
};

pub(super) fn check_direct_create(registry: &Implementations) {
    extern "C" fn record(key: u64, op: HostOp<'_>, _: &mut LocalSlot) -> HostResult {
        if let HostOp::Log(_, label) = op {
            trace(key, label.as_str());
            HostResult::status(Status::OK)
        } else {
            HostResult::status(Status::NOT_READY)
        }
    }
    static RECORDER: HostApi = HostApi {
        invoke: record,
        ..crate::loader::UNAVAILABLE
    };
    let api = registry.original_table("test.echo");
    let mut args = crate::loader::inspection_args(*SOURCE, 1, b"mode='case-source'");
    args.context = u64::MAX;
    args.host = &RECORDER;
    let mut raw = std::ptr::null_mut();
    assert_eq!((api.create)(args, &mut raw), Status::OK);
    assert!(!raw.is_null());
    // SAFETY: 真实原表创建的唯一活句柄，只用该表取消一次，再析构一次。
    unsafe {
        assert_eq!(
            (api.on_control)(raw, Control::Cancel, &mut RNone).status,
            Status::OK
        );
        assert_eq!((api.destroy)(raw), Status::OK);
    }
    for label in ["create", "cancel", "destroy"] {
        assert_eq!(count(u64::MAX, label), 1);
    }
}

fn setup(last: &str, extra: &str) -> (tempfile::TempDir, Manifest, Node) {
    start_trace();
    let libs = PathBuf::from(std::env::var_os("ACE_RUNTIME_LIBS").unwrap());
    let temp = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = temp.path().join("node.toml");
    let base = include_str!("../../../../../tests/fixtures/runtime.toml");
    std::fs::write(&path, format!("{base}\n{extra}")).unwrap();
    let mut m = Manifest::read(&path).unwrap();
    m.services
        .get_mut("handoff")
        .unwrap()
        .private
        .insert("mode".into(), last.into());
    let ids = temp.path().join("identity");
    crate::identity::provision_new(&ids, m.node).unwrap();
    // SAFETY: 仅装载 smoke 本次构建的独立 echo/caller，二者普通表相容，仅 echo 导出启动构造。
    let registry = unsafe { Implementations::load_startup(&m.library_paths(&libs)) }.unwrap();
    let node = Node::new(&m, registry, &ids, Shutdown::new(&m).unwrap()).unwrap();
    (temp, m, node)
}
pub(super) fn input(path: &Path, slot: &str) -> (Deployment, PipeWriter) {
    let (read, write) = std::io::pipe().unwrap();
    assert_eq!(
        // SAFETY: 只设置本测试独家新建的匿名读端，尚未转移或分享。
        unsafe { nix::libc::fcntl(read.as_raw_fd(), nix::libc::F_SETFL, nix::libc::O_NONBLOCK) },
        0
    );
    (
        Deployment::new(
            path,
            BTreeMap::from([(slot.into(), File::from(OwnedFd::from(read)))]),
        )
        .unwrap(),
        write,
    )
}
#[test]
#[ignore = "单独进程的 release 实库；仅交实表不要求库导出专用符号"]
fn table_only_needs_no_optional_constructor() {
    let (temp, m, mut node) = setup("plain", "");
    let path = temp.path().join("startup");
    let d = Deployment::new(&path, BTreeMap::new()).unwrap();
    let (d, t) = node.start_manifest(&m, Some(d)).unwrap().unwrap();
    node.started = true;
    assert_eq!(t.slots.len(), 3);
    d.publish(t).unwrap();
    assert!(path.is_file());
    assert_eq!(count(0, "startup-input-entered"), 0);
    assert_eq!(count(0, "create"), 3);
    node.finish().unwrap();
    assert_eq!(count(0, "destroy"), 3);
}
#[test]
#[ignore = "实库 bootstrap 对 Created 槽错序 Start，沿仅交表入口"]
fn startup_rejects_start_before_prepare() {
    let (temp, m, mut node) = setup("plain", "[wrong-order]\nimplementation='test.echo'");
    let path = temp.path().join("startup");
    let d = Deployment::new(&path, BTreeMap::new()).unwrap();
    assert!(matches!(
        node.start_manifest(&m, Some(d)),
        Err(Status::PROTOCOL)
    ));
    assert!(!path.exists() && !lock(&node.core.state).published);
    assert!(node.resolve("caller").is_none());
    node.finish().unwrap();
    assert_eq!(node.usage(), (0, 0, 0));
    assert_eq!(count(0, "create"), 2);
    assert_eq!(count(0, "cancel"), 2);
    assert_eq!(count(0, "destroy"), 2);
    assert_eq!((count(0, "abi-prepare"), count(0, "abi-start")), (0, 0));
    println!(
        "Created -> Start rejected; no implicit Prepare, Start, claim or table; two real constructed states retired"
    );
}

#[test]
#[ignore = "实库 bootstrap 封实际原槽，拒绝仅有私有表但未预留的关闭别名"]
fn startup_rejects_unreserved_shutdown_alias() {
    // child 有合法服务表，但不在这个实库入口预留的原槽中。
    let (temp, m, mut node) = setup("plain", "[shutdown]\nfirst=['child']");
    let path = temp.path().join("startup");
    let d = Deployment::new(&path, BTreeMap::new()).unwrap();
    assert!(matches!(
        node.start_manifest(&m, Some(d)),
        Err(Status::PROTOCOL)
    ));
    assert!(!path.exists());
    {
        let state = lock(&node.core.state);
        assert!(!state.published && !state.aliases.contains_key("child"));
        assert_eq!(state.actors.len(), 3);
        assert!(state.actors.values().all(|a| {
            *a.phase.borrow() == Phase::Reserved
                && a.address.is_none()
                && a.goal.is_none()
                && a.deadline.is_none()
        }));
    }
    node.finish().unwrap();
    assert_eq!(node.usage(), (0, 0, 0));
    for event in ["create", "startup-input-entered", "cancel", "destroy"] {
        assert_eq!(count(0, event), 0, "{event}");
    }
    println!(
        "shutdown alias child: valid manifest, three real slots Reserved; Protocol before first Create, no publication/table, all reservations reclaimed"
    );
}

#[test]
#[ignore = "同一实库的两个受管初始化动作各在原限时内，总耗时超过一份限时"]
fn startup_action_deadlines_are_independent() {
    let (_temp, m, mut node) = setup("slow-actions", "");
    let began = Instant::now();
    node.start_manifest(&m, None).unwrap();
    assert!(began.elapsed() > Duration::from_millis(m.budgets.timeout_ms.get()));
    let ready = node.resolve("handoff").unwrap();
    let s = lock(&node.core.state);
    let key = s.key(ready.bits()).unwrap();
    assert!(s.actor(key).unwrap().deadline.is_none());
    drop(s);
    assert_eq!(count(key, "abi-prepare"), 1);
    assert_eq!(count(key, "abi-start"), 1);
    assert_eq!(count(key, "slow-action-complete"), 2);
    node.finish().unwrap();
    println!(
        "two successful 2100ms actions with unchanged {}ms per-action budget; no cumulative startup deadline",
        m.budgets.timeout_ms
    );
}

fn rejected(slot: &str, ordinary: usize, special: usize) {
    let (temp, m, mut node) = setup("plain", "");
    let path = temp.path().join("startup");
    let (d, mut w) = input(&path, slot);
    assert!(matches!(
        node.start_manifest(&m, Some(d)),
        Err(Status::DENIED)
    ));
    assert!(!path.exists());
    assert!(!lock(&node.core.state).published);
    node.finish().unwrap();
    assert_eq!(node.usage(), (0, 0, 0));
    assert_eq!(count(0, "create"), ordinary);
    assert_eq!(count(0, "startup-input-entered"), special);
    assert_eq!(count(0, "startup-input-copied"), special);
    assert_eq!(count(0, "cancel"), ordinary);
    assert_eq!(count(0, "destroy"), ordinary);
    assert_eq!(
        w.write(b"x").unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
    println!(
        "slot={slot}: denied before publication, ordinary={ordinary} special={special}, no fallback, all constructed states destroyed, no readers"
    );
}
#[test]
#[ignore = "同一正常清单，仅请求不具备 v1 的槽"]
fn missing_constructor_never_falls_back() {
    rejected("caller", 1, 0)
}
#[test]
#[ignore = "同一正常清单，仅请求具备 v1 但拒绝本次配置的槽"]
fn rejected_constructor_never_falls_back() {
    rejected("handoff", 2, 1)
}
#[test]
#[ignore = "实际专用同步回调，在复制前由既有测试屏障暂停"]
fn cancelled_waiter_does_not_release_driver_input() {
    let (temp, m, mut node) = setup("case-sink-held", "");
    let path = temp.path().join("startup");
    let (d, mut write) = input(&path, "handoff");
    let core = node.core.clone();
    let shutdown = node.shutdown.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = thread::spawn(move || {
        let result = node.start_manifest(&m, Some(d));
        tx.send(matches!(result, Err(Status::STOPPED))).unwrap();
        node.finish().unwrap();
    });
    until("已进入实库专用构造，尚未复制", || {
        count(0, "hold-callback") == 1
    });
    let key = lock(&core.state).aliases["handoff"];
    assert_eq!(count(key, "startup-input-entered"), 1);
    assert_eq!(count(key, "startup-input-copied"), 0);
    shutdown.request(false);
    assert!(rx.recv_timeout(WAIT).unwrap());
    assert!(!path.exists());
    assert!(!lock(&core.state).published);
    assert_eq!(count(key, "startup-input-original-released"), 0);
    trace(key, "startup-waiter-exited-no-table");
    write.write_all(b"original").unwrap();
    release("hold-callback");
    owner.join().unwrap();
    let expected = [
        "startup-input-entered",
        "hold-callback",
        "startup-waiter-exited-no-table",
        "startup-input-copied",
        "startup-input-original-bytes",
        "startup-input-construction-returned",
        "startup-input-original-released",
        "cancel",
        "destroy",
    ];
    let seen: Vec<_> = lock(&PROBE.get().unwrap().0)
        .events
        .iter()
        .filter(|(k, e, _)| *k == key && expected.contains(&e.as_str()))
        .map(|(_, e, _)| e.clone())
        .collect();
    assert_eq!(seen, expected);
    assert_eq!(
        write.write(b"x").unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
    assert!(!path.exists());
    assert!(lock(&core.state).actors.is_empty());
    println!("{}; writer=BrokenPipe", seen.join(" -> "));
}
