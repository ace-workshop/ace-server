//! 一次节点关闭共用一个单调时钟。独立的进程期限不依赖插件、账本锁或 Tokio worker 返回。
use super::*;
use nix::sys::signal::{SigSet, Signal};
use std::{
    io::{self, Read, Write},
    sync::mpsc,
    thread,
    time::Instant as Clock,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum StopStage {
    Open,
    Closing,
    Fault,
}
pub(super) struct Shutdown {
    pub(super) stage: watch::Sender<StopStage>,
    pub(super) core: OnceLock<Weak<Core>>,
    pub(super) log: Arc<logging::Log>,
    start: OnceLock<Clock>,
    finished: Mutex<Option<mpsc::Sender<()>>>,
    cancel_after: Duration,
    timeout: Duration,
}
impl Shutdown {
    pub(super) fn new(m: &Manifest) -> Result<Arc<Self>, StartError> {
        m.validate().map_err(StartError::Config)?;
        Ok(Arc::new(Self {
            stage: watch::channel(StopStage::Open).0,
            core: OnceLock::new(),
            log: Arc::new(logging::Log::start(m.budgets).map_err(StartError::Runtime)?),
            start: OnceLock::new(),
            finished: Mutex::new(None),
            cancel_after: Duration::from_millis(m.shutdown.cancel_after_ms),
            timeout: Duration::from_millis(m.shutdown.timeout_ms),
        }))
    }
    pub(super) fn request(&self, signal: bool) -> Clock {
        let start = *self.start.get_or_init(|| {
            let start = Clock::now();
            let (cancel, hard) = (start + self.cancel_after, start + self.timeout);
            let (tx, rx) = mpsc::channel();
            *lock(&self.finished) = Some(tx);
            if signal {
                self.log.control(format_args!("shutdown trigger=SIGTERM"));
            }
            self.stage.send_replace(StopStage::Closing);
            let events = self.stage.clone();
            thread::Builder::new()
                .name("shutdown-deadline".into())
                .spawn(move || {
                    let expired = |at: Clock| {
                        rx.recv_timeout(at.saturating_duration_since(Clock::now()))
                            == Err(mpsc::RecvTimeoutError::Timeout)
                    };
                    if expired(cancel) {
                        events.send_replace(StopStage::Fault);
                        if expired(hard) {
                            // 不取宿主/输出锁，不并发析构正在运行的 native 回调。
                            // 若只剩停滞的日志刷新，也不续期或报告正常退出。
                            std::process::abort();
                        }
                    }
                })
                .unwrap_or_else(|_| std::process::abort());
            start
        });
        // 直接撤去接纳，不以同步 CLI 恰好走出初始化等待或标准输出返回为前提。
        if let Some(core) = self.core.get().and_then(Weak::upgrade) {
            lock(&core.state).close_entry();
        }
        start
    }
    fn flush(&self) -> io::Result<()> {
        let result = self.log.close();
        lock(&self.finished).take();
        result
    }
}
impl State {
    fn close_entry(&mut self) {
        if self.closing {
            return;
        }
        self.closing = true;
        self.published = false;
        for p in self.ports.values() {
            p.ready.notify_all();
        }
        for a in self.actors.values_mut() {
            a.ordinary = false;
            a.signal.notify_one();
        }
    }
}
impl Node {
    pub(super) fn finish(&mut self) -> Result<(), Status> {
        if self.rt.is_none() {
            return Ok(());
        }
        let result = self.finish_runtime();
        if let Err(e) = result {
            self.core.log.control(format_args!("节点析构：{e:?}"));
        }
        result.and(self.shutdown.flush().map_err(|_| Status::FAULTED))
    }
    fn finish_runtime(&mut self) -> Result<(), Status> {
        let Some(rt) = self.rt.take() else {
            return Ok(());
        };
        let ordered = self.started || *self.shutdown.stage.borrow() != StopStage::Open;
        let start = self.shutdown.request(false);
        let log = &self.core.log;
        let mut stage = self.shutdown.stage.subscribe();
        let (mut records, pending) = {
            let s = lock(&self.core.state);
            let records = s
                .actors
                .iter()
                .map(|(&key, a)| {
                    (
                        if ordered { a.stop_rank } else { 0 },
                        std::cmp::Reverse(key),
                        a.spec.alias.clone(),
                        a.phase.subscribe(),
                        a.budget.clone(),
                    )
                })
                .collect::<Vec<_>>();
            (records, s.pending.len())
        };
        records.sort_unstable_by_key(|r| (r.0, r.1));
        log.control(format_args!(
            "shutdown entry=closed ready=false actors={} pending={pending}",
            records.len()
        ));
        let mut forced = false;
        let mut faulted = false;
        for (_, std::cmp::Reverse(key), alias, rx, _) in &mut records {
            let name = alias.as_deref().unwrap_or("-");
            log.control(format_args!("shutdown stop alias={name:?} key={key}"));
            lock(&self.core.state).stop(*key, Status::STOPPED);
            let gone = |p: &Phase| matches!(p, Phase::Gone(_));
            let phase = rt
                .block_on(async {
                    if !forced {
                        tokio::select! {
                            biased;
                            _ = stage.wait_for(|p| *p == StopStage::Fault) => {},
                            r = rx.wait_for(gone) => return r.map(|p| *p),
                        }
                        forced = true;
                        log.control(format_args!("shutdown deadline=fault cancel=all"));
                        let mut s = lock(&self.core.state);
                        for k in s.actors.keys().copied().collect::<Vec<_>>() {
                            s.stop(k, Status::FAULTED);
                        }
                    }
                    rx.wait_for(gone).await.map(|p| *p)
                })
                .unwrap_or_else(|_| std::process::abort());
            faulted |= phase == Phase::Gone(Status::FAULTED);
            log.control(format_args!(
                "shutdown gone alias={name:?} key={key} phase={phase:?}"
            ));
        }
        // 所有实例的 Gone 都在 Cancel、回收和 destroy 之后。此时只可能剩管理端口的已完成出口。
        {
            let mut s = lock(&self.core.state);
            s.ports.clear();
            if !s.net.reclaimed()
                || !s.actors.is_empty()
                || !s.pending.is_empty()
                || !s.tickets.is_empty()
                || records.iter().any(|r| r.4.used() != 0)
            {
                std::process::abort();
            }
        }
        drop(rt);
        let forced = forced || start.elapsed() >= self.shutdown.cancel_after;
        log.control(format_args!(
            "shutdown runtime=closed pending=0 actors=0 forced={forced} listeners=0"
        ));
        if forced {
            Err(Status::TIMEOUT)
        } else if faulted {
            Err(Status::FAULTED)
        } else {
            Ok(())
        }
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        if self.rt.is_none() {
            return;
        }
        // 管理对象意外在另一 Tokio 上析构时，不能嵌套 block_on 或从异步上下文 drop Runtime。
        let mut finish = || {
            // finish 已在同一序列报告收尾原因，不能再从析构线程写阻塞的输出。
            let _ = self.finish();
        };
        if Handle::try_current().is_ok() {
            thread::scope(|s| {
                s.spawn(finish)
                    .join()
                    .unwrap_or_else(|_| std::process::abort())
            });
        } else {
            finish();
        }
    }
}

/// 在专用 CLI 进程中装载、发布并运行清单，处理 SIGTERM；发布后也接受 stdin 字节或 EOF。
///
/// # Safety
/// 库目录与清单必须由部署方控制，所有库满足 [`Implementations::load_startup`] 的受信约束。
/// 必须从尚未创建其它线程的专用进程主线程调用；本命令在进程寿命内独占 SIGTERM、stdin，
/// 插件不得修改信号掩码或处置。硬期限到达而 native 代码仍不返回时会终止整个进程。
/// # Errors
/// 装载、配置、身份、初始化、信号或标准输入失败均报错；超过协作收尾期限不报告正常退出。
pub unsafe fn run_manifest(m: &Manifest, dir: &Path, ids: &Path) -> Result<(), StartError> {
    // SAFETY: 继承本入口的专用进程及受信库约束，不开启额外交接。
    unsafe { run_manifest_deployed(m, dir, ids, None) }
}
/// 运行同一清单，显式部署时仅在本次成功发布后输出原启动槽的实表。
/// # Safety
/// 与 [`run_manifest`] 的信号、进程及库约束相同；接收私有输入的库只能复制自己 create 当次借用的读端。
/// # Errors
/// 除正常启动／收尾错误，部署槽或输出无效也关闭本次节点并报错。
pub unsafe fn run_manifest_deployed(
    m: &Manifest,
    dir: &Path,
    ids: &Path,
    deployment: Option<Deployment>,
) -> Result<(), StartError> {
    let mut signals = SigSet::empty();
    signals.add(Signal::SIGTERM);
    // 在 dlopen、身份 I/O 和所有线程（含日志输出）创建前屏蔽，由一个普通线程 sigwait。
    let clock = match signals
        .thread_block()
        .map_err(|e| StartError::Runtime(e.into()))
        .and_then(|()| Shutdown::new(m))
    {
        Ok(clock) => clock,
        Err(e) => {
            // 此时没有已启动的节点或日志线程；保留命令的启动错误，stderr 本身可能不可用。
            let _ = writeln!(io::stderr(), "Error: {e:?}");
            return Err(e);
        }
    };
    let signal = Arc::downgrade(&clock);
    let result = (|| {
        thread::Builder::new()
            .name("sigterm".into())
            .spawn(move || {
                loop {
                    match signals.wait() {
                        Ok(Signal::SIGTERM) => break,
                        Err(nix::errno::Errno::EINTR) => continue,
                        _ => std::process::abort(),
                    }
                }
                if let Some(clock) = signal.upgrade() {
                    clock.request(true);
                }
            })
            .map_err(StartError::Runtime)?;
        // SAFETY: 调用方保证启动目录和所有 native 库受信，装载后仍由唯一 driver 持有实例。
        let libs = unsafe { Implementations::load_startup(&m.library_paths(dir)) }
            .map_err(|e| StartError::Config(ConfigError::Library(e)))?;
        let mut node = Node::new(m, libs, ids, clock.clone())?;
        let result = wait_for_stop(&mut node, m, deployment);
        let cleanup = node.finish_runtime().map_err(StartError::Instance);
        result.and(cleanup)
    })();
    // 连启动失败的最终诊断也经这条序列；CLI 不可在解除硬期限后再次写 stderr。
    clock.request(false);
    if let Err(e) = &result {
        clock.log.control(format_args!("Error: {e:?}"));
    }
    result.and(clock.flush().map_err(StartError::Runtime))
}

fn wait_for_stop(
    node: &mut Node,
    m: &Manifest,
    deployment: Option<Deployment>,
) -> Result<(), StartError> {
    let mut stop = node.shutdown.stage.subscribe();
    match node.start_manifest(m, deployment) {
        Ok(output) => {
            node.started = true;
            if *stop.borrow() != StopStage::Open {
                return Ok(());
            }
            if let Some((deploy, table)) = output {
                deploy.publish(table).map_err(StartError::Runtime)?;
            }
            node.core.log.ready(format_args!(
                "清单实例已发布；SIGTERM 停止，stdin_stop={}",
                m.shutdown.stdin_stop
            ));
            if !m.shutdown.stdin_stop {
                node.core
                    .rt
                    .block_on(stop.wait_for(|p| *p != StopStage::Open))
                    .unwrap_or_else(|_| std::process::abort());
                return Ok(());
            }
            // 不把阻塞的终端放进 Tokio blocking 池，否则关 runtime 仍会等它。只供此进程命令使用。
            let (tx, input) = tokio::sync::oneshot::channel();
            thread::Builder::new()
                .name("stdin-stop".into())
                .spawn(move || {
                    let _ = tx.send(std::io::stdin().read(&mut [0])); // SIGTERM 可能已释放接收方。
                })
                .map_err(StartError::Runtime)?;
            node.core.rt.block_on(async {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|p| *p != StopStage::Open) => Ok(()),
                    r = input => r.map_err(|_| StartError::Instance(Status::FAULTED))?.map(|_| ()).map_err(StartError::Runtime),
                }
            })
        }
        Err(Status::STOPPED) if *stop.borrow() != StopStage::Open => {
            node.core
                .log
                .control(format_args!("shutdown startup=interrupted"));
            Ok(())
        }
        Err(e) => Err(StartError::Instance(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{os::unix::process::ExitStatusExt, process::Command};

    struct HeldWriter(mpsc::Sender<()>, mpsc::Receiver<()>);
    impl Write for HeldWriter {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            self.0.send(()).unwrap();
            self.1.recv_timeout(Duration::from_secs(2)).unwrap_err();
            Err(io::ErrorKind::TimedOut.into()) // 负对照失去硬期限时，子进程仍能自行退出。
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn shutdown_stalled_log_drain_cannot_extend_the_original_hard_deadline() {
        const CHILD: &str = "ACE_TEST_STALLED_LOG_DRAIN";
        const MARKER: &str = "writer held before shutdown";
        if std::env::var_os(CHILD).is_some() {
            let (entered, writing) = mpsc::channel();
            let (_release, paused) = mpsc::channel();
            let clock = Shutdown {
                stage: watch::channel(StopStage::Open).0,
                core: OnceLock::new(),
                log: Arc::new(
                    logging::Log::spawn(1, 0, 1, io::sink(), HeldWriter(entered, paused)).unwrap(),
                ),
                start: OnceLock::new(),
                finished: Mutex::new(None),
                cancel_after: Duration::from_millis(60),
                timeout: Duration::from_millis(220),
            };
            clock.log.diagnostic(format_args!("synthetic record"));
            writing.recv_timeout(Duration::from_secs(5)).unwrap();
            println!("{MARKER}");
            let start = clock.request(false);
            assert_eq!(clock.request(false), start);
            drop(clock.flush());
            std::process::exit(2); // 仅原硬期限线程的 SIGABRT 算通过。
        }
        let out = Command::new("sh")
            .args(["-c", "ulimit -c 0; exec \"$@\"", "stalled-log-drain"])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", "runtime::shutdown::tests::shutdown_stalled_log_drain_cannot_extend_the_original_hard_deadline", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            String::from_utf8_lossy(&out.stdout).contains(MARKER),
            "{out:?}"
        );
        assert_eq!(out.status.signal(), Some(Signal::SIGABRT as i32), "{out:?}");
    }
}
