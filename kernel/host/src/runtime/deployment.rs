//! 部署交接只包含成功发布的启动槽。管道内容对宿主完全不透明。
use super::*;
use nix::libc;
use std::{
    fs::File,
    io::{self, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{FileTypeExt, MetadataExt},
    },
    path::PathBuf,
};
use tempfile::NamedTempFile;

pub(super) struct StartupTable {
    pub(super) pid: u32,
    pub(super) node: u16,
    pub(super) boot: u64,
    pub(super) slots: Vec<PublishedSlot>,
}
pub(super) struct PublishedSlot {
    pub(super) alias: String,
    pub(super) implementation: String,
    pub(super) address: ServiceAddress,
}
/// 单次启动的本地输出和槽私有输入。部署者保有匿名管道的全部写端。
pub struct Deployment {
    path: PathBuf,
    pub(super) inputs: BTreeMap<String, File>,
}
impl Deployment {
    /// 在本用户独占的目录中预备实表；目的名已存在、读端不是非阻塞管道或槽重复均拒绝。
    /// # Errors
    /// 返回文件系统错误或非法部署参数；不覆盖既有表。
    pub fn new(path: &Path, inputs: BTreeMap<String, File>) -> io::Result<Self> {
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let meta = parent.symlink_metadata()?;
        // SAFETY: geteuid 无参数、不会访问调用者内存。
        if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        match path.symlink_metadata() {
            Ok(_) => return Err(io::ErrorKind::AlreadyExists.into()),
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => (),
        }
        let mut pipes = std::collections::BTreeSet::new();
        for file in inputs.values() {
            let meta = file.metadata()?;
            // SAFETY: F_GETFL 仅查询本函数借用着的有效描述符。
            let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
            if flags < 0
                || flags & (libc::O_ACCMODE | libc::O_NONBLOCK) != libc::O_NONBLOCK
                || !meta.file_type().is_fifo()
                || !anonymous_pipe(file)?
                || !pipes.insert((meta.dev(), meta.ino()))
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
        }
        Ok(Self {
            path: path.into(),
            inputs,
        })
    }
    pub(super) fn publish(self, table: StartupTable) -> io::Result<()> {
        let mut temp =
            NamedTempFile::new_in(self.path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
        let f = temp.as_file_mut();
        f.write_all(b"ACE-START/1\n")?;
        f.write_all(&table.pid.to_le_bytes())?;
        f.write_all(&table.node.to_le_bytes())?;
        f.write_all(&table.boot.to_le_bytes())?;
        f.write_all(&(table.slots.len() as u32).to_le_bytes())?;
        for slot in table.slots {
            for name in [&slot.alias, &slot.implementation] {
                f.write_all(&(name.len() as u32).to_le_bytes())?;
                f.write_all(name.as_bytes())?;
            }
            f.write_all(&slot.address.bits().to_le_bytes())?;
        }
        f.sync_all()?;
        temp.persist_noclobber(self.path)?;
        Ok(())
    }
    /// 从专用 CLI 进程启动器接管 `槽=读端编号`。不从服务消息或远端配置调用。
    /// # Safety
    /// 限未启动其它线程的专用进程；每个指定编号必须是启动器独占移交且无 Rust 所有者的继承描述符。
    /// # Errors
    /// 无效编号、标准流、重复槽／编号及无效输出均拒绝；已接管的描述符随错误释放。
    pub unsafe fn from_launcher(path: &Path, specs: &[std::ffi::OsString]) -> io::Result<Self> {
        if specs.len() > 4096 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut inputs = BTreeMap::new();
        let mut fds = std::collections::BTreeSet::new();
        for spec in specs {
            let (slot, raw) = spec
                .to_str()
                .and_then(|s| s.rsplit_once('='))
                .ok_or(io::ErrorKind::InvalidInput)?;
            let fd: i32 = raw.parse().map_err(|_| io::ErrorKind::InvalidInput)?;
            if fd < 3
                || slot.is_empty()
                || slot.len() > 128
                || inputs.contains_key(slot)
                || !fds.insert(fd)
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            // SAFETY: F_GETFD 对无效编号报告 EBADF；检查期间没有其它线程打开／关闭描述符。
            if unsafe { libc::fcntl(fd, libc::F_GETFD) } < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: 上面核过有效、唯一且不是标准流；调用方独家转交此进程继承的所有权。
            inputs.insert(slot.to_owned(), unsafe { File::from_raw_fd(fd) });
        }
        Self::new(path, inputs)
    }
}

// 不能只查 S_IFIFO：命名 FIFO 也有同一个文件类型。仅支持本宿主的 Linux/macOS。
#[cfg(target_os = "macos")]
fn anonymous_pipe(file: &File) -> io::Result<bool> {
    let meta = file.metadata()?;
    Ok(meta.dev() == 0 && meta.nlink() == 0)
}
#[cfg(target_os = "linux")]
fn anonymous_pipe(file: &File) -> io::Result<bool> {
    // procfs 的匿名管道链接名由内核产生；命名 FIFO 显示文件系统路径。无 procfs 不开放交接。
    let link = std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    Ok(link == Path::new(&format!("pipe:[{}]", file.metadata()?.ino())))
}
