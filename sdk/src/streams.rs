//! 无运行时依赖的原始流适配。每个方向至多保存一个本库 Waker，不交给宿主。
use crate::{Context, Status, native::*, tasks::lock};
use std::{
    future::{Future, poll_fn},
    task::{Context as TaskContext, Poll},
};

struct Resource {
    ctx: Context,
    h: ResourceHandle,
    closed: bool,
}
impl Resource {
    fn new(ctx: &Context, h: ResourceHandle) -> Result<Self, Status> {
        if h.id == 0 || h.generation == 0 {
            return Err(Status::PROTOCOL);
        }
        Ok(Self {
            ctx: ctx.clone(),
            h,
            closed: false,
        })
    }
    fn poll(
        &mut self,
        cx: &TaskContext<'_>,
        write: bool,
        op: StreamOp<'_>,
    ) -> Poll<Result<StreamResult, Status>> {
        let key = (self.h.id, self.h.generation, write);
        // 先登记，再让宿主试 I/O 并原子订阅反应器。假阳性只会让调用者重试。
        lock(&self.ctx.waiters)
            .streams
            .insert(key, cx.waker().clone());
        let r = self.ctx.invoke_stream(op);
        if matches!(r, Err(Status::PENDING)) {
            Poll::Pending
        } else {
            lock(&self.ctx.waiters).streams.remove(&key);
            Poll::Ready(r)
        }
    }
    fn close(&mut self) -> Result<(), Status> {
        let r = self.ctx.invoke_stream(StreamOp::Close(self.h));
        if matches!(r, Err(Status::DENIED)) && self.ctx.managed {
            // 拥有型流在原 driver 以外 drop 不能操作 socket；只把本代交回原 Actor。
            // 每个唯一 Resource 最多一项，释放前仍占原端点槽。
            lock(&self.ctx.waiters).stream_returns.push(self.h);
            self.ctx.wake();
        }
        self.closed = true;
        self.ctx.stream_ready(self.h);
        r.map(|_| ())
    }
}
impl Drop for Resource {
    fn drop(&mut self) {
        if !self.closed {
            let _ = self.close();
        } // owner 停止可能已先行收回；最终回收不依赖 Drop 成功。
    }
}
impl Context {
    /// 给直接实现同步 Service 的库提交原始流操作，由它自行处理本代 StreamReady。
    /// # Errors
    /// Actor 返回 Denied，须经有驱动预留的受管入口；直接 Service 的 Pending 表示已登记。
    pub fn stream_op(&self, op: StreamOp<'_>) -> Result<StreamResult, Status> {
        if self.managed {
            return Err(Status::DENIED);
        }
        self.invoke_stream(op)
    }
    fn invoke_stream(&self, op: StreamOp<'_>) -> Result<StreamResult, Status> {
        let table = self.api.streams.into_option().ok_or(Status::NOT_READY)?;
        let r = (table.invoke)(self.key, op); // construct 已核常驻表版本/长度。
        if r.status == Status::OK {
            Ok(r)
        } else {
            Err(r.status)
        }
    }
    pub(crate) fn return_streams(&self) {
        if self.limits().stream_tasks == 0 {
            return;
        }
        let handles = std::mem::take(&mut lock(&self.waiters).stream_returns);
        for h in handles {
            let _ = self.invoke_stream(StreamOp::Close(h));
        } // 停止可能已撤销原代。
    }
    pub(crate) fn stream_ready(&self, h: ResourceHandle) {
        let waiters = {
            let mut w = lock(&self.waiters);
            [false, true].map(|side| w.streams.remove(&(h.id, h.generation, side)))
        };
        for w in waiters.into_iter().flatten() {
            w.wake();
        }
    }
    /// 在 Actor 的 Start 或 Running 同步绑定本槽的明确监听端点；不接纳外来数据。
    /// # Errors
    /// 非 Actor 返回 NotReady；无授权、旧阶段、额度不足或绑定失败不交出监听。
    pub fn stream_listen(&self, slot: u16) -> Result<ManagedListener, Status> {
        if !self.managed {
            return Err(Status::NOT_READY);
        }
        let r = self.invoke_stream(StreamOp::Listen(slot))?;
        Ok(ManagedListener {
            resource: Resource::new(self, r.handle)?,
            port: u16::try_from(r.count).map_err(|_| Status::PROTOCOL)?,
        })
    }
    /// 按获准槽拨出，将连接及其协议 Future 一起登记到原 Actor 驱动。等待期间 drop 撤销拨号。
    /// 成功只表示已连接并登记；协议结果由服务自己的 Future 交付。
    /// # Errors
    /// 非 Actor 返回 NotReady；没有端点或驱动容量不会建立连接，权限、连接及停止错误原样返回。
    pub async fn stream_dial<F>(
        &self,
        slot: u16,
        protocol: impl FnOnce(ManagedStream) -> F + Send + 'static,
    ) -> Result<(), Status>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if !self.managed {
            return Err(Status::NOT_READY);
        }
        // 先核端点和拨出槽。Dial 仅保有未 poll 的宿主动作，Connect 前没有发起 TCP 连接。
        let h = self.invoke_stream(StreamOp::Dial(slot))?.handle;
        let mut resource = Resource::new(self, h)?;
        let reservation = self.reserve_stream(None)?;
        poll_fn(|cx| resource.poll(cx, false, StreamOp::Connect(h))).await?;
        reservation.stage(Box::pin(
            async move { protocol(ManagedStream(resource)).await },
        ))
    }
}
/// 本实例独占的监听。端口可以是部署选择的零端口实际绑定值；drop 撤监听。
pub struct ManagedListener {
    resource: Resource,
    port: u16,
}
// 同一监听至多一份 accept；取消这次等待而保留监听时，也应撤掉它在两处登记的 Waker。
struct AcceptWait<'a>(&'a mut Resource);
impl Drop for AcceptWait<'_> {
    fn drop(&mut self) {
        let h = self.0.h;
        self.0.ctx.cancel_accept_wait(h);
        lock(&self.0.ctx.waiters)
            .streams
            .remove(&(h.id, h.generation, false));
    }
}
impl ManagedListener {
    /// 返回已绑定的本地 TCP 端口。
    pub fn port(&self) -> u16 {
        self.port
    }
    /// 在整节点发布后接纳一条连接并登记其协议任务。驱动无空位时等待，不从 backlog 取流。
    /// 成功不是任务已结束；连接只交给本次实际占槽的协议 Future。
    /// # Errors
    /// 失效、停止、任务编号耗尽或真实 I/O 失败时不交连接。
    pub async fn accept<F>(
        &mut self,
        protocol: impl FnOnce(ManagedStream) -> F + Send + 'static,
    ) -> Result<(), Status>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let wait = AcceptWait(&mut self.resource);
        let h = wait.0.h;
        let (reservation, stream) = poll_fn(|cx| {
            let slot = match wait.0.ctx.reserve_stream(Some((h, cx.waker()))) {
                Err(Status::PENDING) => return Poll::Pending,
                r => r?,
            };
            // 暂无 socket／宿主预算时放掉本次暂占；不能让空监听占住同 owner 其它端点的驱动。
            wait.0
                .poll(cx, false, StreamOp::Accept(h))
                .map(|r| Ok((slot, ManagedStream(Resource::new(&wait.0.ctx, r?.handle)?))))
        })
        .await?;
        reservation.stage(Box::pin(async move { protocol(stream).await }))
    }
    /// 只关闭监听，不关已交付流。
    /// # Errors
    /// 已被宿主收回等错误原样返回。
    pub fn close(mut self) -> Result<(), Status> {
        self.resource.close()
    }
}
/// 本实例独占的 TCP 原字节流；无用户态发送队列，drop 关闭本代。
pub struct ManagedStream(Resource);
impl ManagedStream {
    /// 短读至已初始化区域，非空读成功为零表示 EOF。请仅在本实例驱动内 poll。
    /// # Errors
    /// 失效、停止或 I/O 失败返回 Ready(Err)；WouldBlock 只登记等待。
    pub fn poll_read(
        &mut self,
        cx: &mut TaskContext<'_>,
        dst: &mut [u8],
    ) -> Poll<Result<usize, Status>> {
        let n = dst.len();
        self.0
            .poll(cx, false, StreamOp::Read(self.0.h, dst.into()))
            .map(|r| count(r?, n))
    }
    /// 短写一次，只保证本机接受的前缀；不要将 flush 或写入成功视为对端收悉。
    /// # Errors
    /// 失效、停止或 I/O 错误返回 Ready(Err)，确需等写才登记就绪。
    pub fn poll_write(
        &mut self,
        cx: &mut TaskContext<'_>,
        src: &[u8],
    ) -> Poll<Result<usize, Status>> {
        self.0
            .poll(cx, true, StreamOp::Write(self.0.h, src.into()))
            .map(|r| count(r?, src.len()))
    }
    /// 关闭写半边，仍可读取最终响应和 EOF。
    /// # Errors
    /// 流已撤销或系统关闭失败时返回错误。
    pub fn poll_shutdown_write(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Status>> {
        self.0
            .poll(cx, true, StreamOp::ShutdownWrite(self.0.h))
            .map(|r| r.map(|_| ()))
    }
    /// 关闭双向 socket，不等待对端；正在运行的协议任务仍保有驱动槽直到完成或取消。
    /// # Errors
    /// 已失效或宿主已停止时返回相应错误。
    pub fn close(mut self) -> Result<(), Status> {
        self.0.close()
    }
}
fn count(r: StreamResult, n: usize) -> Result<usize, Status> {
    let used = r.count as usize;
    if used <= n {
        Ok(used)
    } else {
        Err(Status::PROTOCOL)
    }
}
