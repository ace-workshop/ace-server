//! 原启动槽的 V1 读端只在同步构造中复制；读到 EOF 的 Future 仍归原 driver。
use crate::{Context, Status};
use std::{
    fs::File,
    io::{self, Read},
    os::{
        fd::{AsRawFd, BorrowedFd},
        unix::fs::FileTypeExt,
    },
    time::{Duration, Instant},
};

/// 服务侧独占的非阻塞管道读端。普通构造的业务字节不能产生该类型。
pub struct StartupInput(File);
impl StartupInput {
    /// 在专用同步构造中取得本槽的独立副本，不保存借来的编号。
    /// # Errors
    /// 不能复制或不是约定的只读非阻塞管道时拒绝安装。
    pub fn copy_from(input: BorrowedFd<'_>) -> Result<Self, Status> {
        Self::from_owned(File::from(
            input.try_clone_to_owned().map_err(|_| Status::DENIED)?,
        ))
    }
    /// 在本库内验证已拥有的管道读端。此入口不从配置解析编号，也不借用其它槽的资源。
    /// # Errors
    /// 非管道、非只读、非阻塞标志缺失或查询失败返回 Denied 并关闭传入的文件。
    pub fn from_owned(file: File) -> Result<Self, Status> {
        // SAFETY: F_GETFL 只查询本函数持有的有效 File，不改变描述符状态。
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
        if flags < 0
            || flags & (libc::O_NONBLOCK | libc::O_ACCMODE) != libc::O_NONBLOCK
            || !file.metadata().is_ok_and(|m| m.file_type().is_fifo())
        {
            return Err(Status::DENIED);
        }
        Ok(Self(file))
    }
    /// 在原 driver 的受管 timer 上等完整 EOF，最多 4096 字节；返回或取消即关闭读端。
    /// # Errors
    /// 到原 30 秒期限、读错或超长即永久失败，不安装部分输入。
    pub async fn receive(mut self, ctx: &Context, started: Instant) -> Result<Vec<u8>, Status> {
        let until = started + Duration::from_secs(30);
        let mut timer = ctx.timer(10, 10)?;
        let mut bytes = Vec::new();
        while !self.complete(&mut bytes, until)? {
            timer.tick().await?;
        }
        Ok(bytes)
    }
    fn complete(&mut self, bytes: &mut Vec<u8>, until: Instant) -> Result<bool, Status> {
        loop {
            if Instant::now() >= until {
                return Err(Status::TIMEOUT);
            }
            let mut buf = [0; 4097];
            match self.0.read(&mut buf[..4097 - bytes.len()]) {
                Ok(0) if !bytes.is_empty() => return Ok(true),
                Ok(n) if n > 0 && bytes.len() + n <= 4096 => bytes.extend_from_slice(&buf[..n]),
                Ok(_) => return Err(Status::PROTOCOL),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) =>
                {
                    return Ok(false);
                }
                Err(_) => return Err(Status::PROTOCOL),
            }
        }
    }
}
