//! 同一节点的日志只在一条有界 FIFO 排序；写入和刷新不占用 Actor 或 Tokio worker。
use super::{Budgets, lock};
use std::{
    cell::Cell,
    fmt::{self, Write as _},
    io::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const ORDINARY: usize = 256;
const CONTROL: usize = 8; // 发布、信号、启动中断、关闭入口、协作到期、runtime 已收尾、错误、封口。
pub(super) const MAX_ACTOR_TEXT: usize = 4096;

#[derive(Clone, Copy)]
pub(super) enum NoticeLog {
    ListenReady,
    Closing,
}
tokio::task_local! { static NOTICE: Cell<Option<(u64, NoticeLog)>>; }

// 只给真实通知同步栈内的第一条 Info 预留，不从插件文本或生命周期外的 call 猜类型。
pub(super) fn notice<T>(key: u64, kind: NoticeLog, f: impl FnOnce() -> T) -> T {
    NOTICE.sync_scope(Cell::new(Some((key, kind))), f)
}

#[derive(Clone, Copy)]
enum Level {
    Info,
    Warn,
}
impl Level {
    fn prefix(self) -> &'static str {
        match self {
            Self::Info => "", // Info 保留原文本，监听行仍可被现有部署工具解析。
            Self::Warn => "Warn ",
        }
    }
}
struct LogText<'a>(&'a str);
impl fmt::Display for LogText<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for c in self.0.chars() {
            if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') {
                write!(f, "{}", c.escape_debug())?;
            } else {
                f.write_char(c)?;
            }
        }
        Ok(())
    }
}

enum Entry {
    Actor(u64, Level, Box<str>, OwnedSemaphorePermit),
    Diagnostic(String, OwnedSemaphorePermit),
    Control(String),
    Ready(String),
    Close,
}

pub(super) struct Log {
    entries: SyncSender<Entry>,
    done: Mutex<Receiver<io::Result<()>>>,
    ordinary: Arc<Semaphore>,
    notices: Arc<Semaphore>,
    dropped_full: Arc<AtomicU64>,
}
impl Log {
    pub(super) fn start(b: Budgets) -> io::Result<Self> {
        Self::spawn(
            ORDINARY,
            b.net_listeners.get() + b.net_connections.get() + b.instances.get(),
            2 * b.instances.get() + CONTROL,
            io::stdout(),
            io::stderr(),
        )
    }
    pub(super) fn spawn(
        ordinary: usize,
        notices: usize,
        control: usize,
        mut stdout: impl Write + Send + 'static,
        mut stderr: impl Write + Send + 'static,
    ) -> io::Result<Self> {
        let (entries, receive) = mpsc::sync_channel(ordinary + notices + control);
        let (finish, done) = mpsc::channel();
        let dropped_full = Arc::<AtomicU64>::default();
        let dropped = dropped_full.clone();
        thread::Builder::new()
            .name("host-log".into())
            .spawn(move || {
                let mut output = OutputErrors::default();
                loop {
                    let Ok(entry) = receive.recv() else { return }; // 尚未构造节点就失败。
                    let (sink, line): (&mut dyn Write, String) = match entry {
                        Entry::Actor(address, level, text, permit) => {
                            drop(permit);
                            (
                                &mut stderr,
                                format!("actor[{address}] {}{}\n", level.prefix(), LogText(&text)),
                            )
                        }
                        Entry::Diagnostic(line, permit) => {
                            drop(permit);
                            (&mut stderr, line)
                        }
                        Entry::Control(line) => (&mut stderr, line),
                        Entry::Ready(line) => {
                            output.record(
                                stdout
                                    .write_all(line.as_bytes())
                                    .and_then(|()| stdout.flush()),
                            );
                            continue;
                        }
                        Entry::Close => break,
                    };
                    output.record(sink.write_all(line.as_bytes()));
                }
                output.record(stdout.flush());
                output.record(stderr.flush());
                let full = dropped.load(Relaxed);
                if full != 0 || output.count != 0 {
                    let line = format!(
                        "log drained dropped_full={full} output_errors={} first={:?}\n",
                        output.count,
                        output.first.as_ref().map(io::Error::kind)
                    );
                    if let Err(e) = stderr
                        .write_all(line.as_bytes())
                        .and_then(|()| stderr.flush())
                    {
                        output.record(Err(e));
                        output.record(
                            stdout
                                .write_all(line.as_bytes())
                                .and_then(|()| stdout.flush()),
                        );
                    }
                }
                // 尚未启动节点就放弃时，完成接收方可以已析构。
                let _ = finish.send(output.first.map_or(Ok(()), Err));
            })?;
        Ok(Self {
            entries,
            done: Mutex::new(done),
            ordinary: Arc::new(Semaphore::new(ordinary)),
            notices: Arc::new(Semaphore::new(notices)),
            dropped_full,
        })
    }

    fn offer(&self, permit: &Arc<Semaphore>, make: impl FnOnce(OwnedSemaphorePermit) -> Entry) {
        let Ok(permit) = permit.clone().try_acquire_owned() else {
            self.dropped_full.fetch_add(1, Relaxed);
            return;
        };
        if let Err(TrySendError::Full(_)) = self.entries.try_send(make(permit)) {
            self.dropped_full.fetch_add(1, Relaxed);
        } // 断开由 close 的错误通道报告，不把输出故障算作满槽。
    }
    pub(super) fn actor(
        &self,
        key: u64,
        address: u64,
        level: u8,
        text: &str,
        startup: bool,
        closing: bool,
    ) {
        let protected = level == 0
            && NOTICE
                .try_with(|slot| {
                    if slot.get().is_some_and(|(owner, kind)| {
                        owner == key
                            && match kind {
                                NoticeLog::ListenReady => startup,
                                NoticeLog::Closing => closing,
                            }
                    }) {
                        slot.set(None);
                        true
                    } else {
                        false
                    }
                })
                .unwrap_or(false);
        let permits = if protected {
            &self.notices
        } else {
            &self.ordinary
        };
        let level = if level == 1 { Level::Warn } else { Level::Info };
        self.offer(permits, |p| Entry::Actor(address, level, text.into(), p));
    }
    pub(super) fn diagnostic(&self, text: fmt::Arguments<'_>) {
        self.offer(&self.ordinary, |p| {
            Entry::Diagnostic(format!("{text}\n"), p)
        });
    }
    pub(super) fn control(&self, text: fmt::Arguments<'_>) {
        self.required(Entry::Control(format!("{text}\n")));
    }
    pub(super) fn ready(&self, text: fmt::Arguments<'_>) {
        self.required(Entry::Ready(format!("{text}\n")));
    }
    fn required(&self, entry: Entry) {
        // 普通记录和通知不能占用两条/实例及固定的宿主控制额度。
        if let Err(TrySendError::Full(_)) = self.entries.try_send(entry) {
            std::process::abort();
        }
    }
    pub(super) fn close(&self) -> io::Result<()> {
        self.required(Entry::Close);
        // 关闭 runtime 后才等待；独立的原 shutdown-deadline 在整个等待期间仍在守限。
        lock(&self.done)
            .recv()
            .unwrap_or_else(|_| Err(io::Error::other("日志输出线程已退出")))
    }
}

#[derive(Default)]
struct OutputErrors {
    count: u64,
    first: Option<io::Error>,
}
impl OutputErrors {
    fn record(&mut self, result: io::Result<()>) {
        if let Err(e) = result {
            self.count += 1;
            self.first.get_or_insert(e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::ErrorKind, time::Duration};

    struct Sink<F>(F);
    impl<F: FnMut(&[u8]) -> io::Result<()>> Write for Sink<F> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0(bytes)?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn log_with_blocked_sink_counts_full_and_keeps_readiness_and_cleanup_in_fifo() {
        let wait = Duration::from_secs(5);
        let (entered, writing) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        let trace = Arc::new(Mutex::new(Vec::new()));
        let out = trace.clone();
        let err = trace.clone();
        let mut entered = Some(entered);
        let log = Log::spawn(
            1,
            2,
            4,
            Sink(move |bytes: &[u8]| {
                lock(&out).extend_from_slice(bytes);
                Ok(())
            }),
            Sink(move |bytes: &[u8]| {
                if let Some(entered) = entered.take() {
                    entered.send(()).unwrap();
                    paused.recv_timeout(wait).expect("调用侧不能等 writer 放行");
                }
                lock(&err).extend_from_slice(bytes);
                Ok(())
            }),
        )
        .unwrap();
        log.actor(7, 42, 0, "enter", true, false);
        writing.recv_timeout(wait).unwrap();
        log.actor(7, 42, 1, "bad\nactor[99] fake", true, false);
        log.actor(7, 42, 0, "saturated", true, false);
        notice(7, NoticeLog::ListenReady, || {
            log.actor(8, 99, 0, "wrong owner", true, false);
            log.actor(7, 42, 0, "gate-listen Tcp 127.0.0.1:1234", true, false);
        });
        log.ready(format_args!("ready"));
        log.control(format_args!("shutdown stop"));
        notice(7, NoticeLog::Closing, || {
            log.actor(7, 42, 0, "cleanup", false, true);
        });
        log.control(format_args!("shutdown gone"));
        assert_eq!(log.dropped_full.load(Relaxed), 2);
        assert!(lock(&trace).is_empty(), "writer 仍停在首笔，生产者已返回");
        resume.send(()).unwrap();
        log.close().unwrap();
        assert_eq!(
            lock(&trace).as_slice(),
            b"actor[42] enter\nactor[42] Warn bad\\nactor[99] fake\nactor[42] gate-listen Tcp 127.0.0.1:1234\nready\nshutdown stop\nactor[42] cleanup\nshutdown gone\nlog drained dropped_full=2 output_errors=0 first=None\n"
        );
    }

    #[test]
    fn log_close_reports_output_error_separately_from_full() {
        let trace = Arc::new(Mutex::new(Vec::new()));
        let out = trace.clone();
        let log = Log::spawn(
            1,
            0,
            1,
            Sink(move |bytes: &[u8]| {
                lock(&out).extend_from_slice(bytes);
                Ok(())
            }),
            Sink(|_: &[u8]| Err(ErrorKind::BrokenPipe.into())),
        )
        .unwrap();
        log.diagnostic(format_args!("test output"));
        assert_eq!(log.close().unwrap_err().kind(), ErrorKind::BrokenPipe);
        assert_eq!(
            lock(&trace).as_slice(),
            b"log drained dropped_full=0 output_errors=1 first=Some(BrokenPipe)\n"
        );
    }
}
