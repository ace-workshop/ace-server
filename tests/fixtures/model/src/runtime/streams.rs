//! 两端都只用原 Actor 的受管流；测试命令不含地址、句柄或要转发的任意负载。
use super::*;
use ace_server_sdk::{ManagedListener, ManagedStream};

struct DriverDrop(Context);
impl Drop for DriverDrop {
    fn drop(&mut self) {
        log(&self.0, "stream-driver-drop");
    }
}
async fn read(stream: &mut ManagedStream, dst: &mut [u8]) -> Result<usize, Status> {
    poll_fn(|cx| stream.poll_read(cx, dst)).await
}
async fn write(stream: &mut ManagedStream, mut src: &[u8]) -> Result<usize, Status> {
    let mut writes = 0;
    while !src.is_empty() {
        let n = poll_fn(|cx| stream.poll_write(cx, src)).await?;
        if n == 0 {
            return Err(Status::UNREACHABLE);
        }
        writes += 1;
        src = &src[n..];
    }
    Ok(writes)
}
async fn wait_read(
    ctx: &Context,
    stream: &mut ManagedStream,
    dst: &mut [u8],
    tag: &str,
) -> Result<usize, Status> {
    let mut first = true;
    poll_fn(|cx| {
        let p = stream.poll_read(cx, dst);
        if p.is_pending() && std::mem::take(&mut first) {
            log(ctx, tag);
        }
        p
    })
    .await
}
async fn incoming(ctx: &Context, mut stream: ManagedStream) -> Result<(), Status> {
    let _drop = DriverDrop(ctx.clone());
    let mut data = [0; 300];
    let first = wait_read(ctx, &mut stream, &mut data, "stream-read-pending").await?;
    if !(1..data.len()).contains(&first) {
        return Err(Status::PROTOCOL);
    }
    let mut offset = first;
    while offset < data.len() {
        let n = read(&mut stream, &mut data[offset..]).await?;
        if n == 0 {
            return Err(Status::PROTOCOL);
        }
        offset += n;
    }
    data.reverse();
    let writes = write(&mut stream, &data).await?;
    if writes < 2 {
        return Err(Status::PROTOCOL);
    }
    poll_fn(|cx| stream.poll_shutdown_write(cx)).await?;
    let mut last = [0];
    if read(&mut stream, &mut last).await? != 1 || last != [0xa3] {
        return Err(Status::PROTOCOL);
    }
    log(
        ctx,
        &format!("stream-raw-300 first-read={first} writes={writes} half-close-read=a3"),
    );
    wait_read(ctx, &mut stream, &mut last, "stream-cancel-pending").await?;
    Err(Status::PROTOCOL) // 对端仍开写；本次正式停止必须丢弃 Future，不能回到这里。
}
// 用现有普通实例的有界 CMD(34)/CMD(11) 交接，socket 已关而原协议 Future 仍须 await。
async fn finish_after_close(ctx: &Context, tag: &str) {
    let handoff =
        ServiceAddress::try_from(ok(ctx.command(HostOp::Resolve("handoff".into()))).unwrap())
            .unwrap();
    let result = ctx
        .call(CMD, handoff, Word(34), 3000, 8)
        .unwrap()
        .await
        .unwrap();
    assert_eq!(result.0, 10);
    log(ctx, tag);
}
pub(super) fn accept<const C: bool>(
    state: State<Fixture<C>>,
    mut listener: ManagedListener,
) -> Handler {
    Box::pin(async move {
        let ctx = state.with(|s| s.ctx.clone());
        listener
            .accept(move |mut stream| async move {
                let mut byte = [0];
                assert_eq!(
                    wait_read(&ctx, &mut stream, &mut byte, "stream-old-read-pending")
                        .await
                        .unwrap(),
                    1
                );
                assert_eq!(byte, *b"o");
                write(&mut stream, b"O").await.unwrap();
                stream.close().unwrap();
                finish_after_close(&ctx, "stream-old-driver-finished").await;
            })
            .await
            .unwrap();
        state.with(|s| s.listener = Some(listener));
    })
}
async fn next_accept<const C: bool>(
    state: State<Fixture<C>>,
    ctx: &Context,
) -> Result<u64, Status> {
    let mut listener = state.with(|s| s.listener.take()).ok_or(Status::NOT_READY)?;
    let driver = ctx.clone();
    {
        let mut accept = std::pin::pin!(listener.accept(move |stream| async move {
            incoming(&driver, stream)
                .await
                .expect("新一代入站原字节实收/回写");
        }));
        let mut first = true;
        poll_fn(|cx| {
            let p = accept.as_mut().poll(cx);
            if p.is_pending() && std::mem::take(&mut first) {
                log(ctx, "stream-next-accept-pending");
            }
            p
        })
        .await?;
    }
    state.with(|s| s.listener = Some(listener));
    Ok(63)
}
async fn unexpected_stream(_: ManagedStream) {
    panic!("本次操作不应交付流");
}
pub(super) async fn command<const C: bool>(
    state: State<Fixture<C>>,
    ctx: &Context,
    command: u64,
) -> Result<u64, Status> {
    match command {
        60 => {
            if ctx.stream_listen(1).err() != Some(Status::DENIED)
                || ctx.stream_dial(1, unexpected_stream).await != Err(Status::DENIED)
                || ctx.stream_op(StreamOp::Dial(1)).err() != Some(Status::DENIED)
            {
                return Err(Status::PROTOCOL);
            }
            Ok(60)
        }
        61 => {
            if ctx.stream_listen(1).err() != Some(Status::DENIED) {
                return Err(Status::PROTOCOL);
            }
            let driver = ctx.clone();
            ctx.stream_dial(1, move |mut stream| async move {
                write(&mut stream, b"raw-dial\0\xff")
                    .await
                    .expect("拨出首写");
                let mut data = [0; 8];
                let mut used = 0;
                while used < data.len() {
                    let n = read(&mut stream, &mut data[used..])
                        .await
                        .expect("对端应答");
                    if n == 0 {
                        break;
                    }
                    used += n;
                }
                assert_eq!(used, 4);
                write(&mut stream, &data[..used])
                    .await
                    .expect("EOF 后仍能写");
                stream.close().expect("显式关闭已连接流");
                log(&driver, "stream-dial-eof-close");
                finish_after_close(&driver, "stream-dial-driver-finished").await;
            })
            .await?;
            Ok(61)
        }
        62 => Ok(u64::from(
            ctx.stream_dial(1, unexpected_stream)
                .await
                .err()
                .ok_or(Status::PROTOCOL)?
                .0,
        )),
        63 => next_accept(state, ctx).await,
        _ => Err(Status::UNKNOWN_METHOD),
    }
}
