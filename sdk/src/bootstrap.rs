//! 预编译 Rust 入口的同步调用封装。原槽没有消息源或业务 context。
use crate::{ServiceAddress, Status, native::*};
use abi_stable::{
    prefix_type::PrefixTypeTrait,
    std_types::ROption::{RNone, RSome},
};
use std::{
    num::NonZeroU64,
    panic::{AssertUnwindSafe, catch_unwind},
};

/// 本次启动的原槽凭据；不是可投递的服务地址。
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct StartupSlot(NonZeroU64);

/// 仅在宿主的一次同步启动调用中使用。
pub struct Bootstrap<'a>(BootstrapArgs<'a>);
impl Bootstrap<'_> {
    /// 此配置是否显式给出可选服务表；不检查 alias 或 Running。
    pub fn configured(&self, name: &str) -> bool {
        // SAFETY: 仅由宿主的同步 run 参数构造，不保存、不跨线程。
        unsafe { (self.0.ops.configured)(self.0.context, name.into()) }
    }

    /// 按固定服务名预留一个实际原槽。首次 Create 之后不能再增加原槽。
    /// # Errors
    /// 缺实现、名称重复、配额或启动已终结时失败。
    pub fn reserve(&mut self, name: &str) -> Result<StartupSlot, Status> {
        let mut id = 0;
        // SAFETY: 原同步调用仍有效，空输出仅由本栈拥有。
        check(unsafe { (self.0.ops.reserve)(self.0.context, name.into(), &mut id) })?;
        Ok(StartupSlot(NonZeroU64::new(id).ok_or(Status::PROTOCOL)?))
    }

    /// 首次调用封住原槽集合，再以实际原 driver 完成此槽 Create。
    /// # Errors
    /// 原槽、阶段、保护配置不符或动作停止／失败／超时时返回对应状态。
    pub fn create(&mut self, slot: StartupSlot) -> Result<(), Status> {
        // SAFETY: 原同步调用仍有效；宿主按本次集合核句柄。
        check(unsafe { (self.0.ops.create)(self.0.context, slot.0.get()) })
    }

    /// 在已 Create 槽的实际 Prepare 中传给构造方确切的原槽参数。
    /// # Errors
    /// 错序、目标非本次已创建槽或未在动作期限内完成时失败。
    pub fn prepare(&mut self, slot: StartupSlot, targets: &[StartupSlot]) -> Result<(), Status> {
        let ids: Vec<_> = targets.iter().map(|s| s.0.get()).collect();
        // SAFETY: 参数及唯一原启动控制只借到同步返回。
        check(unsafe { (self.0.ops.prepare)(self.0.context, slot.0.get(), ids.as_slice().into()) })
    }

    /// 在已 Prepare 槽的实际 Start 中传入已认领原槽，成功后精确认领当前实例。
    /// # Errors
    /// 错序、目标无效、启动动作或精确认领失败；无半发布结果。
    pub fn start(
        &mut self,
        slot: StartupSlot,
        targets: &[StartupSlot],
    ) -> Result<ServiceAddress, Status> {
        let ids: Vec<_> = targets.iter().map(|s| s.0.get()).collect();
        let mut address = 0;
        // SAFETY: 同一同步控制；输出仅在返回 OK 后读取，所有借用限于本栈。
        check(unsafe {
            (self.0.ops.start)(
                self.0.context,
                slot.0.get(),
                ids.as_slice().into(),
                &mut address,
            )
        })?;
        ServiceAddress::try_from(address).map_err(|_| Status::PROTOCOL)
    }

    /// 顺序启动不需要装配参数的单一已预留原槽。
    /// # Errors
    /// 原样返回任一动作或认领的失败。
    pub fn start_service(&mut self, slot: StartupSlot) -> Result<ServiceAddress, Status> {
        self.create(slot)?;
        self.prepare(slot, &[])?;
        self.start(slot, &[])
    }
}

fn check(s: Status) -> Result<(), Status> {
    match s {
        Status::OK => Ok(()),
        e if e.is_failure() => Err(e),
        _ => Err(Status::PROTOCOL),
    }
}

/// 在 Rust 一侧同步执行已选的入口，捕获 panic 并映射返回状态。
/// # Safety
/// `args` 必须来自本次有效的宿主同步调用，操作表和控制记录均须活至返回。
#[doc(hidden)]
pub unsafe fn run_bootstrap(
    args: BootstrapArgs<'_>,
    entry: fn(&mut Bootstrap<'_>) -> Result<(), Status>,
) -> Status {
    match catch_unwind(AssertUnwindSafe(|| entry(&mut Bootstrap(args)))) {
        Ok(Ok(())) => Status::OK,
        Ok(Err(e)) if e.is_failure() => e,
        Ok(Err(_)) => Status::PROTOCOL,
        Err(_) => Status::FAULTED,
    }
}

/// 从薄库返回只含一次性引导的根模块。
#[doc(hidden)]
pub fn bootstrap_root(bootstrap: &'static BootstrapEntry) -> ServiceModuleRef {
    ServiceModule {
        abi_version: crate::abi::ABI_VERSION,
        service: RNone,
        bootstrap: RSome(bootstrap),
    }
    .leak_into_prefix()
}

/// 导出由 Rust 函数组装的唯一启动入口，不登记服务实现。
#[macro_export]
macro_rules! export_bootstrap {
    ($entry:path) => {
        #[abi_stable::export_root_module]
        fn root() -> $crate::native::ServiceModuleRef {
            static ENTRY: $crate::native::BootstrapEntry = $crate::native::BootstrapEntry { run };
            unsafe extern "C" fn run(args: $crate::native::BootstrapArgs<'_>) -> $crate::Status {
                // SAFETY: 同代宿主按根布局、映像和同步入口契约传入本次控制。
                unsafe { $crate::run_bootstrap(args, $entry) }
            }
            $crate::bootstrap_root(&ENTRY)
        }
    };
}
