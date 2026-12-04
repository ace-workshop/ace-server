//! S3-I 本机段：V1 安装的固定 API → KV 边；默认不监听、不认证、不转授。
mod deployment;
#[cfg(feature = "http1")]
pub mod http1;
#[cfg(feature = "pgsql")]
pub mod pgsql;

use ace_server_sdk::{
    Context, Managed, ManagedBytes, RpcMethod, ServiceAddress, Status, TypedRpcError,
    native::{Body, Entry, Method, Outbound, ReplyBudget, Representation},
};
use std::{future::Future, time::Instant};

pub use deployment::{ApiSlot, KvContract, KvOperation, KvSources};

/// 本次安装的单一出站边；源 context、精确目标和契约在接收启动输入后固定。
pub struct ApiRoute<Q, R> {
    ctx: Context,
    #[cfg(feature = "http1")]
    slot: ApiSlot,
    target: ServiceAddress,
    call: Call<Q, R>,
    digest: String,
}

enum Call<Q, R> {
    Read(Method),
    Write(RpcMethod<Q, R>, u64),
}

impl<Q, R> ApiRoute<Q, R> {
    /// 实表给出的精确目标，仅用于对账，不从别名续接。
    pub fn target(&self) -> ServiceAddress {
        self.target
    }

    /// 本槽实际安装的完整交接字节的 SHA-256。
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// 认证方提交已按固定只读契约编码的字节；源为本槽、双 Bytes、无推送令牌。
    /// # Errors
    /// 本槽未获该边则拒绝；SDK 继续报告编码之外的提交、期限及完成错误。
    pub fn read_until(
        &self,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<impl Future<Output = Result<ManagedBytes, Status>> + Send + use<Q, R>, Status> {
        let Call::Read(m) = self.call else {
            return Err(Status::DENIED);
        };
        let ms = deadline
            .saturating_duration_since(Instant::now())
            .as_millis();
        if ms == 0 {
            return Err(Status::TIMEOUT);
        }
        self.ctx.raw_call_until(
            Outbound {
                destination: self.target.bits(),
                wire: m.wire,
                body: Body {
                    representation: Representation::Bytes,
                    bytes: bytes.into(),
                },
                timeout_ms: u64::try_from(ms).unwrap_or(u64::MAX),
                reply: ReplyBudget {
                    representation: Representation::Bytes,
                    ceiling: m.max_reply_bytes,
                },
                entry: Entry::Player {
                    push_session: Default::default(),
                },
            },
            deadline,
        )
    }

    /// 管理认证方以原期限提交固定写法；SDK 以本槽的 Service 入口发送。
    /// # Errors
    /// 只读槽拒绝写；SDK 返回原提交、期限和完成错误，不重试。
    pub fn write_until(
        &self,
        value: Q,
        deadline: Instant,
    ) -> Result<
        impl Future<Output = Result<Managed<R>, TypedRpcError>> + Send + use<Q, R>,
        TypedRpcError,
    >
    where
        R: Send + 'static,
    {
        let Call::Write(m, limit) = self.call else {
            return Err(Status::DENIED.into());
        };
        self.ctx.call_until(m, self.target, value, deadline, limit)
    }
}
