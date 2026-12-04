use super::*;
use abi_stable::std_types::RSliceMut;

/// 原始 TCP 端点操作。不接受地址、描述符或跨调用的缓冲区。
#[repr(u8)]
#[derive(StableAbi)]
pub enum StreamOp<'a> {
    /// 绑定本实例获准的监听槽，同步返回句柄和实际端口。
    Listen(u16),
    /// 预留本实例获准的拨出槽；须用 Connect 推进至成功。
    Dial(u16),
    /// 非阻塞接纳监听上的一条流，成功签发另一资源句柄。
    Accept(ResourceHandle),
    /// 推进原拨号，不发起第二次连接。
    Connect(ResourceHandle),
    /// 读入已初始化切片的前缀；非空读成功为零才是 EOF。
    Read(ResourceHandle, RSliceMut<'a, u8>),
    /// 写出只读切片的前缀；计数仅表示本机写入。
    Write(ResourceHandle, RSlice<'a, u8>),
    /// 关闭写半边，不影响后续读取。
    ShutdownWrite(ResourceHandle),
    /// 撤销本代监听、拨号或连接，不等待远端收悉。
    Close(ResourceHandle),
}
/// 只有成功才有输出；Pending 是已登记等待的 WouldBlock，不是 RPC 错误。
#[repr(C)]
#[derive(Clone, Copy, StableAbi)]
pub struct StreamResult {
    /// 操作的即时结果。
    pub status: Status,
    /// Listen、Dial、Accept 成功时的本代句柄。
    pub handle: ResourceHandle,
    /// Listen 的实际端口，或 Read/Write 的实际字节数。
    pub count: u32,
}
impl StreamResult {
    /// 仅返回状态，没有字节数或有效句柄。
    pub const fn status(status: Status) -> Self {
        Self {
            status,
            handle: ResourceHandle {
                id: 0,
                generation: 0,
            },
            count: 0,
        }
    }
}
/// 本机受管流表版本；与帧修订、节点协议和启动构造相互独立。
pub const STREAM_API_V1: u32 = 1;
/// 只有递归布局及本表表头均匹配时才调用。
#[repr(C)]
#[derive(StableAbi)]
pub struct StreamApi {
    /// 本表的精确字节数。
    pub size: u32,
    /// 受管流表版本。
    pub version: u32,
    /// 按宿主绑定的实例 context 操作；绝不在调用栈回调插件。
    pub invoke: extern "C" fn(u64, StreamOp<'_>) -> StreamResult,
}
impl CreateArgs<'_> {
    /// 在进入普通或专用业务构造前核对宿主表与流预留组合。
    /// # Errors
    /// 不相容返回 Protocol；实例要求驱动槽而宿主没有流表则返回 NotReady。
    pub fn validate_host(&self) -> Result<(), Status> {
        if self.host.abi_version != ABI_VERSION
            || self.host.abi_size != size_of::<HostApi>() as u32
            || self.limits.stream_tasks >= self.limits.task_slots.get()
        {
            return Err(Status::PROTOCOL);
        }
        match self.host.streams.into_option() {
            Some(api)
                if api.version != STREAM_API_V1 || api.size != size_of::<StreamApi>() as u32 =>
            {
                Err(Status::PROTOCOL)
            }
            None if self.limits.stream_tasks != 0 => Err(Status::NOT_READY),
            _ => Ok(()),
        }
    }
}
