//! I 夹具的 KV→PG 固定读写契约；不携带 SQL、选路或权限。
#![no_std]

use ace_codec::{Codec, TypedMethod};

mod schema;

/// I 夹具 PG 薄库的实现键；不代表已安装来源或数据库就绪。
pub const IMPLEMENTATION: &str = "pgsql";

/// 可信 KV 下跳预算的上限（毫秒）；接收方仍须收紧到真实入站截止和本地限额。
pub const MAX_BUDGET_MS: u32 = 5000;

/// `read-one`：读原固定键，不携带其它键或读范围。
#[cfg_attr(feature = "codec_ace", derive(ace_serialize_derive::AceSerialize))]
pub struct ReadOne {
    /// KV 提交时剩余的整毫秒，零不合法。
    #[cfg_attr(feature = "codec_ace", ace(order = 0))]
    pub budget_ms: u32,
}

/// `put-one`：在同一借出连接更新原固定键并提交。
#[cfg_attr(feature = "codec_ace", derive(ace_serialize_derive::AceSerialize))]
pub struct PutOne {
    /// KV 提交时剩余的整毫秒，零不合法。
    #[cfg_attr(feature = "codec_ace", ace(order = 0))]
    pub budget_ms: u32,
    /// 待写入的合成整数。
    #[cfg_attr(feature = "codec_ace", ace(order = 1))]
    pub value: i32,
}

/// 一行权威结果；写只在确认提交后返回此类型。
#[derive(Clone, Copy)]
#[cfg_attr(feature = "codec_ace", derive(ace_serialize_derive::AceSerialize))]
pub struct ValueVersion {
    /// 固定键的整数值。
    #[cfg_attr(feature = "codec_ace", ace(order = 0))]
    pub value: i32,
    /// 当前版本；每次提交的写增加一次。
    #[cfg_attr(feature = "codec_ace", ace(order = 1))]
    pub version: u64,
}

/// 以双方实际 codec 装配 `read-one`（1603）及成功响应上限。
pub const fn read_one<C: Codec<ReadOne> + Codec<ValueVersion>>()
-> TypedMethod<C, ReadOne, ValueVersion> {
    TypedMethod::call(1603, 1024)
}

/// 以双方实际 codec 装配 `put-one`（1604）及成功响应上限。
pub const fn put_one<C: Codec<PutOne> + Codec<ValueVersion>>()
-> TypedMethod<C, PutOne, ValueVersion> {
    TypedMethod::call(1604, 1024)
}
