use crate::{
    Context, Status,
    native::{Progress, ResourceHandle},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, Weak},
    task::{Context as TaskContext, Wake, Waker},
};

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}
/// 插件内部拥有的、可迁移的业务片段；不允许跨回调保存借用或非 Send 状态。
/// ```compile_fail
/// use ace_server_sdk::Handler;
/// let local = std::rc::Rc::new(1);
/// let _: Handler = Box::pin(async move { std::future::pending::<()>().await; drop(local); });
/// ```
pub type Handler = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
#[derive(Default)]
pub(crate) struct Ready {
    next: u64,
    stream_count: usize, // 含暂存中的交接；这些 id 也属于 live，但登记驱动前不排队。
    accept_waiters: BTreeMap<(u64, u64), Waker>,
    staged: BTreeMap<u64, Handler>,
    stopped: bool,
    live: BTreeSet<u64>,
    queue: VecDeque<u64>,
}
struct Signal {
    id: u64,
    ready: Weak<Mutex<Ready>>,
    ctx: Context,
}
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if let Some(r) = self.ready.upgrade() {
            let mut r = lock(&r);
            if r.live.contains(&self.id) && !r.queue.contains(&self.id) {
                r.queue.push_back(self.id);
                drop(r);
                self.ctx.wake();
            }
        }
    }
}
pub(crate) struct Tasks {
    ctx: Context,
    ready: Arc<Mutex<Ready>>,
    tasks: BTreeMap<u64, (Handler, Waker, bool)>,
}
impl Tasks {
    pub fn new(ctx: &mut Context) -> Self {
        let ready = Arc::default();
        ctx.driver = Arc::downgrade(&ready);
        Self {
            ctx: ctx.clone(),
            ready,
            tasks: BTreeMap::new(),
        }
    }
    pub fn has_capacity(&self) -> bool {
        let r = lock(&self.ready);
        r.live.len() - r.stream_count
            < (self.ctx.limits().task_slots.get() - self.ctx.limits().stream_tasks) as usize
            && r.next != u64::MAX
    }
    fn signal(&self, id: u64) -> Waker {
        Waker::from(Arc::new(Signal {
            id,
            ready: Arc::downgrade(&self.ready),
            ctx: self.ctx.clone(),
        }))
    }
    pub fn insert(&mut self, f: Handler) {
        debug_assert!(self.has_capacity());
        let mut r = lock(&self.ready);
        r.next += 1;
        let id = r.next;
        r.live.insert(id);
        r.queue.push_back(id);
        drop(r);
        self.tasks.insert(id, (f, self.signal(id), false));
        self.ctx.wake();
    }
    pub fn poll(&mut self, n: u32) -> Progress {
        for _ in 0..n {
            let mut r = lock(&self.ready);
            let Some(id) = r.queue.pop_front() else { break };
            let staged = r.staged.remove(&id);
            drop(r);
            if let Some(f) = staged {
                self.tasks.insert(id, (f, self.signal(id), true));
            }
            let (f, w, stream) = self.tasks.get_mut(&id).expect("只有活任务能登记就绪");
            if f.as_mut().poll(&mut TaskContext::from_waker(w)).is_ready() {
                let waiters = lock(&self.ready).finish(id, *stream);
                self.tasks.remove(&id);
                for w in waiters.into_values() {
                    w.wake();
                }
            }
        }
        let more_ready = u8::from(!lock(&self.ready).queue.is_empty());
        Progress {
            status: Status::OK,
            more_ready,
            task_capacity: u8::from(self.has_capacity()),
        }
    }
    pub fn cancel(&mut self) {
        let old = std::mem::replace(
            &mut *lock(&self.ready),
            Ready {
                stopped: true,
                ..Ready::default()
            },
        );
        drop(old);
        self.tasks.clear();
    }
}

impl Ready {
    fn finish(&mut self, id: u64, stream: bool) -> BTreeMap<(u64, u64), Waker> {
        if self.live.remove(&id) {
            self.queue.retain(|&k| k != id);
            if stream {
                self.stream_count -= 1;
                return std::mem::take(&mut self.accept_waiters);
            }
        } // Cancel 可能已收回未交付的预留。
        BTreeMap::new()
    }
}

// 拨号、或一次非阻塞接纳先占同一任务集中的 id；期间不交 socket、不 poll 用户 Future。
// 此凭据不可克隆。成功转入 staged 后由原 Tasks 在协议 Future 完成或 Cancel 时归还。
pub(crate) struct StreamReservation {
    ctx: Context,
    id: u64,
    staged: bool,
}
impl StreamReservation {
    pub(crate) fn stage(mut self, task: Handler) -> Result<(), Status> {
        let ready = self.ctx.driver.upgrade().ok_or(Status::STOPPED)?;
        let mut r = lock(&ready);
        if r.stopped {
            return Err(Status::STOPPED);
        }
        r.staged.insert(self.id, task);
        r.queue.push_back(self.id);
        self.staged = true;
        drop(r);
        self.ctx.wake();
        Ok(())
    }
}
impl Drop for StreamReservation {
    fn drop(&mut self) {
        if !self.staged
            && let Some(ready) = self.ctx.driver.upgrade()
        {
            let waiters = lock(&ready).finish(self.id, true);
            for w in waiters.into_values() {
                w.wake();
            }
        }
    }
}
impl Context {
    pub(crate) fn reserve_stream(
        &self,
        listener: Option<(ResourceHandle, &Waker)>,
    ) -> Result<StreamReservation, Status> {
        let limit = self.limits().stream_tasks;
        if limit == 0 || !self.managed {
            return Err(Status::DENIED);
        }
        let ready = self.driver.upgrade().ok_or(Status::STOPPED)?;
        let mut r = lock(&ready);
        if r.stopped {
            return Err(Status::STOPPED);
        }
        // 留末个编号给已经通过 has_capacity 的普通入站。
        if r.next >= u64::MAX - 1 {
            return Err(Status::BUSY);
        }
        if r.stream_count >= limit as usize {
            if let Some((h, w)) = listener {
                r.accept_waiters.insert((h.id, h.generation), w.clone());
                return Err(Status::PENDING);
            }
            return Err(Status::BUSY);
        }
        r.next += 1;
        let id = r.next;
        r.live.insert(id);
        r.stream_count += 1;
        Ok(StreamReservation {
            ctx: self.clone(),
            id,
            staged: false,
        })
    }
    pub(crate) fn cancel_accept_wait(&self, h: ResourceHandle) {
        if let Some(ready) = self.driver.upgrade() {
            lock(&ready).accept_waiters.remove(&(h.id, h.generation));
        }
    }
}
