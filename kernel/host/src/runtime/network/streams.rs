//! 原始 TCP 只在原 driver 的同步片段中 poll。反应器只唤醒宿主的合并记录，不持有插件 Waker。
use super::*;
use crate::config::{StreamDirection, StreamEndpoint};
use std::{
    collections::HashSet,
    future::Future,
    io,
    ops::Bound::{Excluded, Unbounded},
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll, Wake, Waker},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpSocket, TcpStream},
};

tokio::task_local! { pub(in crate::runtime) static OWNER: u64; }
pub(in crate::runtime) static API: StreamApi = StreamApi {
    size: size_of::<StreamApi>() as u32,
    version: STREAM_API_V1,
    invoke,
};
extern "C" fn invoke(key: u64, op: StreamOp<'_>) -> StreamResult {
    guard(|| {
        ACTIVE
            .get()
            .and_then(Weak::upgrade)
            .ok_or(Status::STOPPED)
            .and_then(|c| c.stream_op(key, op))
            .unwrap_or_else(StreamResult::status)
    })
}
struct Signal {
    ready: AtomicBool,
    driver: Arc<Notify>,
}
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if !self.ready.swap(true, Ordering::AcqRel) {
            self.driver.notify_one();
        }
    }
}
pub(in crate::runtime) struct StreamSlot {
    owner: u64,
    h: ResourceHandle,
    endpoint: StreamEndpoint,
    listener: bool,
    waiting_publish: bool,
    waiting_capacity: bool,
    signal: Arc<Signal>,
    // 临时取走仅表示 owner 的一次锁外同步系统调用；预留与代次仍在账。
    socket: Option<Socket>,
}
enum Socket {
    Listen(TcpListener),
    Dial(Pin<Box<dyn Future<Output = io::Result<TcpStream>> + Send>>),
    Connected(TcpStream),
    Failed(Status),
}
#[derive(Default)]
pub(in crate::runtime) struct Streams {
    slots: BTreeMap<u64, StreamSlot>,
    pub(super) listener_quota: usize,
    pub(super) connection_quota: usize,
}
impl Streams {
    #[cfg(test)]
    pub(in crate::runtime) fn connection_handles(&self, owner: u64) -> Vec<ResourceHandle> {
        self.slots
            .values()
            .filter(|s| s.owner == owner && !s.listener)
            .map(|s| s.h)
            .collect()
    }
    pub(in crate::runtime) fn reserve(&mut self, endpoints: &[StreamEndpoint]) {
        for e in endpoints {
            self.listener_quota += usize::from(e.direction == StreamDirection::Listen);
            self.connection_quota += usize::from(e.connections.get());
        }
    }
    pub(in crate::runtime) fn release(&mut self, endpoints: &[StreamEndpoint]) {
        for e in endpoints {
            self.listener_quota -= usize::from(e.direction == StreamDirection::Listen);
            self.connection_quota -= usize::from(e.connections.get());
        }
    }
    pub(in crate::runtime) fn reclaimed(&self) -> bool {
        self.slots.is_empty() && self.listener_quota == 0 && self.connection_quota == 0
    }
    pub(in crate::runtime) fn published(&mut self) {
        for s in self.slots.values_mut() {
            if std::mem::take(&mut s.waiting_publish) {
                s.signal.wake_by_ref();
            }
        }
    }
    pub(in crate::runtime) fn revoke(&mut self, key: u64) -> Vec<StreamSlot> {
        self.slots
            .extract_if(.., |_, s| s.owner == key)
            .map(|(_, s)| s)
            .collect()
    }
    pub(in crate::runtime) fn has_notice(&self, id: u64) -> bool {
        self.slots.contains_key(&id)
    }
    pub(in crate::runtime) fn notice(
        &self,
        key: u64,
        last: &mut u64,
        refused: &HashSet<u64>,
    ) -> Option<ResourceHandle> {
        let (&id, slot) = self
            .slots
            .range((Excluded(*last), Unbounded))
            .chain(self.slots.range(..=*last))
            .find(|(id, s)| {
                s.owner == key
                    && !refused.contains(id)
                    && s.signal.ready.swap(false, Ordering::AcqRel)
            })?;
        *last = id;
        Some(slot.h)
    }
    pub(in crate::runtime) fn settle(&self, h: ResourceHandle, accepted: bool) {
        if !accepted && let Some(s) = self.slots.get(&h.id).filter(|s| s.h == h) {
            s.signal.ready.store(true, Ordering::Release);
        }
    }
    fn owned(&mut self, key: u64, h: ResourceHandle) -> Result<&mut StreamSlot, Status> {
        let s = self
            .slots
            .get_mut(&h.id)
            .filter(|s| s.h == h)
            .ok_or(Status::NOT_FOUND)?;
        if s.owner != key {
            return Err(Status::DENIED);
        }
        Ok(s)
    }
    fn room(&self, key: u64, e: StreamEndpoint, listener: bool) -> bool {
        let max = if listener {
            1
        } else {
            usize::from(e.connections.get())
        };
        self.slots
            .values()
            .filter(|s| s.owner == key && s.endpoint.slot == e.slot && s.listener == listener)
            .count()
            < max
    }
    fn remove(&mut self, key: u64, h: ResourceHandle) -> Result<StreamSlot, Status> {
        self.owned(key, h)?;
        let removed = self.slots.remove(&h.id).ok_or(Status::NOT_FOUND)?;
        if !removed.listener
            && let Some(l) = self
                .slots
                .values_mut()
                .find(|s| s.owner == key && s.endpoint.slot == removed.endpoint.slot && s.listener)
            && std::mem::take(&mut l.waiting_capacity)
        {
            l.signal.wake_by_ref();
        }
        Ok(removed)
    }
}
impl State {
    fn reserve_stream(
        &mut self,
        key: u64,
        e: StreamEndpoint,
        listener: bool,
    ) -> Result<ResourceHandle, Status> {
        if !self.net.streams.room(key, e, listener) {
            return Err(Status::BUSY);
        }
        let mut ids = self.ids;
        let h = ResourceHandle {
            id: ids.issue()?,
            generation: ids.issue()?,
        };
        let driver = self.actor(key)?.signal.clone();
        self.net.streams.slots.insert(
            h.id,
            StreamSlot {
                owner: key,
                h,
                endpoint: e,
                listener,
                waiting_publish: false,
                waiting_capacity: false,
                signal: Arc::new(Signal {
                    ready: AtomicBool::new(false),
                    driver,
                }),
                socket: None,
            },
        );
        self.ids = ids;
        Ok(h)
    }
}
fn listen(e: StreamEndpoint) -> io::Result<(Socket, u32)> {
    let socket = if e.address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.bind(e.address)?;
    let listener = socket.listen(e.connections.get().into())?;
    let port = listener.local_addr()?.port();
    Ok((Socket::Listen(listener), port.into()))
}
impl Core {
    fn stream_op(&self, key: u64, op: StreamOp<'_>) -> Result<StreamResult, Status> {
        let mut s = lock(&self.state);
        let phase = s.phase(key)?;
        if phase.ending().is_some() {
            return Err(Status::STOPPED);
        }
        let actor = s.actor(key)?;
        if actor.spec.streams.is_empty() {
            return Err(Status::DENIED);
        }
        if OWNER.try_with(|owner| *owner).ok() != Some(key) {
            return Err(Status::DENIED);
        }
        if let StreamOp::Close(h) = op {
            let removed = s.net.streams.remove(key, h)?;
            drop(s);
            drop(removed);
            return Ok(StreamResult::status(Status::OK));
        }
        if s.closing {
            return Err(Status::STOPPED);
        }
        if phase != Phase::Running
            && !(phase == Phase::Starting && matches!(op, StreamOp::Listen(_)))
        {
            return Err(Status::NOT_READY);
        }
        if let StreamOp::Listen(slot) | StreamOp::Dial(slot) = op {
            let listener = matches!(op, StreamOp::Listen(_));
            let e = *actor
                .spec
                .streams
                .iter()
                .find(|e| {
                    e.slot.get() == slot && listener == (e.direction == StreamDirection::Listen)
                })
                .ok_or(Status::DENIED)?;
            let h = s.reserve_stream(key, e, listener)?;
            drop(s);
            let result = if listener {
                listen(e)
            } else {
                Ok((Socket::Dial(Box::pin(TcpStream::connect(e.address))), 0))
            };
            let mut s = lock(&self.state);
            match result {
                Ok((socket, count)) if !s.closing && s.phase(key)? == phase => {
                    s.net.streams.owned(key, h)?.socket = Some(socket);
                    Ok(StreamResult {
                        status: Status::OK,
                        handle: h,
                        count,
                    })
                }
                result => {
                    let _removed = s.net.streams.remove(key, h)?;
                    drop(s);
                    Err(if result.is_err() {
                        Status::UNREACHABLE
                    } else {
                        Status::STOPPED
                    })
                }
            }
        } else {
            let h = match &op {
                StreamOp::Accept(h)
                | StreamOp::Connect(h)
                | StreamOp::Read(h, _)
                | StreamOp::Write(h, _)
                | StreamOp::ShutdownWrite(h) => *h,
                _ => return Err(Status::PROTOCOL),
            };
            let published = s.published;
            let record = s.net.streams.owned(key, h)?;
            let e = record.endpoint;
            if record.listener != matches!(op, StreamOp::Accept(_))
                || matches!(op, StreamOp::Connect(_)) && e.direction != StreamDirection::Dial
            {
                return Err(Status::PROTOCOL);
            }
            if !published {
                record.waiting_publish = true;
                #[cfg(test)]
                {
                    drop(s);
                    crate::runtime::tests::trace(key, "stream-await-publish");
                }
                return Err(Status::PENDING);
            }
            if matches!(op, StreamOp::Accept(_)) && !s.net.streams.room(key, e, false) {
                s.net.streams.owned(key, h)?.waiting_capacity = true;
                return Err(Status::PENDING);
            }
            if s.actor(key)?.stream_ops_left == 0 {
                s.net.streams.owned(key, h)?.signal.wake_by_ref();
                #[cfg(test)]
                if matches!(op, StreamOp::Read(..)) {
                    drop(s);
                    crate::runtime::tests::trace(
                        key,
                        &format!("stream-read-budget {}:{}", h.id, h.generation),
                    );
                }
                return Err(Status::PENDING);
            }
            let record = s.net.streams.owned(key, h)?;
            let waker = Waker::from(record.signal.clone());
            let mut socket = record.socket.take().ok_or(Status::NOT_READY)?;
            drop(s);
            let mut cx = Context::from_waker(&waker);
            let cap = self
                .b
                .net_frame_bytes
                .get()
                .min(self.b.payload_bytes.get() as usize);
            let transfer = matches!(
                op,
                StreamOp::Read(..) | StreamOp::Write(..) | StreamOp::ShutdownWrite(_)
            );
            let result = socket.poll(op, &mut cx, cap);
            let mut s = lock(&self.state);
            let live = !s.closing && s.phase(key)? == Phase::Running;
            let record = s.net.streams.owned(key, h)?;
            record.socket = Some(socket);
            // 关停不能撤销已实际读/写的前缀，也不能在此时再交付一个新连接。
            if !live && !(transfer && result.is_ok()) {
                drop(s);
                return Err(Status::STOPPED);
            }
            let (count, accepted) = result?;
            // 真 WouldBlock 不扣成功进展额度，否则同轮先读后写可能永远等不到写。
            s.actor_mut(key)?.stream_ops_left -= 1;
            let mut r = StreamResult {
                count,
                ..StreamResult::status(Status::OK)
            };
            if let Some(stream) = accepted {
                r.handle = s.reserve_stream(key, e, false)?;
                s.net.streams.owned(key, r.handle)?.socket = Some(Socket::Connected(stream));
            }
            Ok(r)
        }
    }
}
fn ready<T>(r: Poll<io::Result<T>>) -> Result<T, Status> {
    match r {
        Poll::Ready(v) => v.map_err(|_| Status::UNREACHABLE),
        Poll::Pending => Err(Status::PENDING),
    }
}
impl Socket {
    fn poll(
        &mut self,
        op: StreamOp<'_>,
        cx: &mut Context<'_>,
        cap: usize,
    ) -> Result<(u32, Option<TcpStream>), Status> {
        let count = match (self, op) {
            (Self::Listen(l), StreamOp::Accept(_)) => {
                return Ok((0, Some(ready(l.poll_accept(cx))?.0)));
            }
            (s @ Self::Dial(_), StreamOp::Connect(_)) => {
                let Self::Dial(f) = s else {
                    return Err(Status::PROTOCOL);
                };
                match ready(f.as_mut().poll(cx)) {
                    Ok(stream) => *s = Self::Connected(stream),
                    Err(e) => {
                        if e != Status::PENDING {
                            *s = Self::Failed(e);
                        }
                        return Err(e);
                    }
                }
                0
            }
            (Self::Connected(_), StreamOp::Connect(_)) => 0,
            (Self::Connected(s), StreamOp::Read(_handle, mut dst)) => {
                let n = cap.min(dst.len());
                if n == 0 {
                    return Ok((0, None));
                }
                let mut buf = ReadBuf::new(&mut dst.as_mut_slice()[..n]);
                let read = Pin::new(s).poll_read(cx, &mut buf);
                #[cfg(test)]
                if read.is_pending() {
                    OWNER.with(|key| {
                        crate::runtime::tests::trace(
                            *key,
                            &format!(
                                "stream-read-socket-pending {}:{}",
                                _handle.id, _handle.generation
                            ),
                        )
                    });
                }
                ready(read)?;
                buf.filled().len()
            }
            (Self::Connected(s), StreamOp::Write(_, src)) => {
                if src.is_empty() {
                    return Ok((0, None));
                }
                ready(Pin::new(s).poll_write(cx, &src.as_slice()[..cap.min(src.len())]))?
            }
            (Self::Connected(s), StreamOp::ShutdownWrite(_)) => {
                ready(Pin::new(s).poll_shutdown(cx))?;
                0
            }
            (Self::Failed(e), _) => return Err(*e),
            _ => return Err(Status::NOT_READY),
        };
        Ok((count as u32, None))
    }
}
