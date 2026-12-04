//! 隔离的普通消息比较。收件实例没有 manage，也不实现生产管理协议。
use super::*;
use ace_server_sdk::StartupInput;
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
const GENERATION: u64 = 17;
const TEST_INTENT: u64 = (GENERATION << 8) | 1; // 本测试域的模板号 1。
#[derive(Clone, Copy)]
struct PinnedSource {
    boot: u64,
    address: ServiceAddress,
}
#[derive(Default)]
pub(super) struct SourceCheck {
    input: Option<StartupInput>,
    pinned: Option<(PinnedSource, Instant)>,
    entries: u64,
    decision: Option<u64>,
}
impl SourceCheck {
    pub fn config(input: Option<StartupInput>, bytes: &[u8]) -> Result<(Self, &[u8]), Status> {
        let mut check = Self::default();
        let Some(input) = input else {
            return Ok((check, bytes));
        };
        let rest = bytes;
        if !matches!(rest, b"case-sink" | b"case-sink-held") {
            return Err(Status::DENIED);
        }
        check.input = Some(input);
        Ok((check, rest))
    }
    pub fn running<const C: bool>(state: State<Fixture<C>>) -> Option<Handler> {
        let (input, ctx) = state.with(|s| Some((s.source_check.input.take()?, s.ctx.clone())))?;
        let now = Instant::now();
        Some(Box::pin(async move {
            let result = async {
                let bytes = input.receive(&ctx, now).await?;
                let mut parts = std::str::from_utf8(&bytes)
                    .map_err(|_| Status::PROTOCOL)?
                    .split_whitespace();
                if parts.next() != Some("case-pin/1") {
                    return Err(Status::PROTOCOL);
                }
                let mut num = || {
                    parts
                        .next()
                        .and_then(|n| n.parse::<u64>().ok())
                        .ok_or(Status::PROTOCOL)
                };
                let (generation, boot, own, source) = (num()?, num()?, num()?, num()?);
                let address = ServiceAddress::try_from(source).map_err(|_| Status::PROTOCOL)?;
                if parts.next().is_some()
                    || generation != GENERATION
                    || boot != ctx.boot()
                    || own != ctx.address().bits()
                    || address.node() != ctx.address().node()
                    || own == source
                {
                    return Err(Status::DENIED);
                }
                state.with(|s| {
                    s.source_check.pinned = Some((
                        PinnedSource { boot, address },
                        Instant::now() + Duration::from_secs(5),
                    ))
                });
                log(
                    &ctx,
                    &format!(
                        "case-installed generation={generation} digest={:x}",
                        Sha256::digest(&bytes)
                    ),
                );
                Ok(())
            }
            .await;
            if let Err(e) = result {
                log(&ctx, &format!("case-install-failed {e:?}"));
            }
        }))
    }
    pub fn handle<const C: bool>(state: State<Fixture<C>>, msg: Incoming) -> Handler {
        let source = msg.source();
        let service = matches!(msg.entry(), Entry::Service);
        let ctx = state.with(|s| s.ctx.clone());
        let role = state.with(|s| s.config.clone());
        if role == b"case-sink" {
            let preflight = state.with(|s| {
                s.source_check
                    .pinned
                    .map(|(p, until)| (p, p.address == source && service, until))
            });
            return msg.handle(CMD, move |q| async move {
                let (p,auth,until) = preflight.ok_or(Status::NOT_READY)?;
                // 只读核原映射／单调累计占槽次数，不能用先占后还蒙混。
                if q.0==0 {return Ok(Word(state.with(|s|s.source_check.entries)))}
                if q.0!=TEST_INTENT || Instant::now()>=until {return Err(Status::PROTOCOL.into())}
                state.with(|s| {
                    let c=&mut s.source_check;
                    if c.decision.is_some(){return Err(Status::BUSY.into())}
                    if !auth {
                        log(&ctx,&format!("case-source-denied pinned={} actual={} boot={} service={service} entries={} decisions=0", p.address.bits(), source.bits(),p.boot,c.entries));
                        return Err(Status::DENIED.into());
                    }
                    c.entries+=1;
                    c.decision=Some(q.0); // 仅中性测试决定，无管理命令或子地址。
                    Ok(Word(q.0))
                })
            });
        }
        msg.handle(CMD, move |q| async move {
            if q.0 != 1 {
                return Err(Status::PROTOCOL.into());
            }
            if role != b"case-source" {
                return Err(Status::DENIED.into());
            }
            Ok(Word(
                ctx.call(CMD, ctx.resolve("case-sink")?, Word(TEST_INTENT), 1000, 8)?
                    .await?
                    .0,
            ))
        })
    }
}
