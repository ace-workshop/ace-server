//! 一次同步启动控制的 native 边界，不提供消息源、服务 context 或运行期控制权。
use super::*;

/// 由启动调用持有，返回后所有借用和原槽句柄失效。
#[repr(C)]
#[derive(StableAbi)]
pub struct BootstrapArgs<'a> {
    /// 宿主的本次排他状态，不能解析或保留。
    pub context: *mut (),
    /// 仅在入口同步调用栈上使用。
    pub ops: &'a BootstrapOps,
}

/// 本次入口可调用的有限操作；状态码不与返回句柄或地址复用。
#[repr(C)]
#[derive(StableAbi)]
pub struct BootstrapOps {
    /// 配置中是否有此可选服务表；不查运行别名或实例。
    pub configured: unsafe extern "C" fn(*mut (), RStr<'_>) -> bool,
    /// 按配置名预留一个真实原槽，成功时给出本次句柄而非地址。
    pub reserve: unsafe extern "C" fn(*mut (), RStr<'_>, &mut u64) -> Status,
    /// 封住预留集合并推进一次原 Create。
    pub create: unsafe extern "C" fn(*mut (), u64) -> Status,
    /// 按调用方给定的本次原槽传入已创建的确址并推进 Prepare。
    pub prepare: unsafe extern "C" fn(*mut (), u64, RSlice<'_, u64>) -> Status,
    /// 按本次原槽传入 Running 确址，Start 成功并认领才交出地址。
    pub start: unsafe extern "C" fn(*mut (), u64, RSlice<'_, u64>, &mut u64) -> Status,
}

/// 只由同代根声明的同步入口函数。
#[repr(C)]
#[derive(StableAbi)]
pub struct BootstrapEntry {
    /// # Safety
    /// 宿主须持有本次唯一、有效的启动控制和同映像已核入口。仅同步调用一次；入口不保留入参、不跨 ABI unwind。
    pub run: unsafe extern "C" fn(BootstrapArgs<'_>) -> Status,
}

/// 由宿主按原槽登记的一项确址；不是可再解析或转授的能力。
#[repr(C)]
#[derive(Clone, Copy, StableAbi)]
pub struct StartupTarget<'a> {
    /// 本次原槽的配置别名，仅用于在给定确址中选择。
    pub alias: RStr<'a>,
    /// 该原槽已签发的本机地址。
    pub address: u64,
    /// 作本次回调输入时，该原槽是否已认领。
    pub running: bool,
}

/// 只在本次 Prepare 或 Start 的同步回调中借用的精确目标列表。
#[repr(transparent)]
#[derive(Clone, Copy, StableAbi)]
pub struct StartupTargets<'a>(RSlice<'a, StartupTarget<'a>>);
impl<'a> StartupTargets<'a> {
    /// 不带装配目标（如普通动态实例）。
    pub const EMPTY: Self = Self(RSlice::from_slice(&[]));

    /// 包装宿主已经核验的本次原槽地址。
    pub const fn new(targets: &'a [StartupTarget<'a>]) -> Self {
        Self(RSlice::from_slice(targets))
    }

    /// 只在这次输入里选择，不查运行时的别名映射。
    /// # Errors
    /// 没有指定此别名或输入不是有效地址时失败。
    pub fn get(self, alias: &str) -> Result<ServiceAddress, Status> {
        self.find(alias, false)
    }

    /// 选择本次输入中已经认领的目标。
    /// # Errors
    /// 与 `get` 相同，或所选目标尚未认领。
    pub fn running(self, alias: &str) -> Result<ServiceAddress, Status> {
        self.find(alias, true)
    }

    fn find(self, alias: &str, running: bool) -> Result<ServiceAddress, Status> {
        let t = self
            .0
            .as_slice()
            .iter()
            .find(|t| t.alias == alias)
            .ok_or(Status::NOT_FOUND)?;
        if running && !t.running {
            return Err(Status::NOT_READY);
        }
        ServiceAddress::try_from(t.address).map_err(|_| Status::PROTOCOL)
    }
}
