# 原生 TCP 与 KCP 传输

服务用 `Context::net_listen(transport, "IP:port")` 申请自己的监听。Create 内只预留原 owner／代次的槽；默认 Gate 在实际 Start 配对成功后才激活。接纳只签发句柄；绑定成功或失败另由 `ListenReady` / `ListenFailed` 报告。端口 0 表示由系统选取，使用成功事件中的实际端点。Prepare/Start 可用所属监听结果推进同一动作；全部清单动作完成且 owner 已发布之前，不开放玩家传输握手或交付 `Accepted` / `Data`（TCP 内核可能已经接收连接到 backlog）。网络任务只做 I/O，不进入插件；在**同一个 Tokio runtime** 的唯一 Actor driver 上，事件的字节只借给这一次回调。这一分帧传输没有因独立的原始流能力而更改帧头或方法摘要；本机表另见[插件 ABI](plugin-abi.md)。

- **TCP** 双方先交换固定公共 `Hello`。之后直接使用公共帧头的 `body_len`，没有第二层长度字：先读 104 字节，只有请求再读 12 字节扩展。先核对域、字段与总长再申请 body；半包保留，粘包逐帧交付。帧间 FIN 是正常关闭；已开始读取但不完整的帧遇到 FIN 是 Protocol，实际 I/O 失败是 Unreachable。Linux/macOS 上，即使业务读取暂停、写队列空闲，仍独立观察对端读方向终态。普通字节可读并不表示关闭；若字节留在内核，只观察半关闭通知，不为它们额外取帧。
- **KCP** 的 UDP 外层先做 `Hello(nonce) → Offer → Confirm → Ready`。nonce 和 token 用系统随机源，epoch 取节点启动身份；同源、同 nonce 重试沿用候选，不延长期限或替换现有会话。每监听最多 32 个未确认候选，3 秒到期；只有通过 Confirm 且资源足够才创建消息核心。每份 Data 都核对实际端点、epoch、token、conv；不支持 NAT 迁移。建立后公共 `Hello` 和每个完整应用帧各占**一条 KCP 消息**，并非一个 UDP 包就是一帧。公共 Hello 超时 3 秒。
- KCP 关闭撤销本地 token；没有 FIN/半关闭。只有通过本会话完整段预检的入站报文才更新 idle；本地输出、重传、重复握手和错域/越界报文不会续命。框架握手和应用方法身份都不是登录、认证或加密。

## 预算与回收

`[budgets]` 中 `net_listeners`（默认 16）和 `net_connections`（64）是节点总槽数；`net_buffer_bytes`（64 MiB）是网络会话受管负载的总预算，独立于 RPC/pending 和业务邮箱。`net_frame_bytes` 是**含头总长**，默认 149352，范围 116 B 至 4 MiB；KCP 的有效上限还不能超过 127 片。`net_idle_ms`（默认 30000）仅限 KCP，非零且不超过一天。固定段元数据、每监听的一份 UDP 读缓冲及内核 socket 缓冲不按应用 body 收费，不把预算解释为 RSS。

每次接纳同时预留连接、Accepted、Closed、初始读取/一份待交付帧和本地写容量；任一不足不产生 Accepted。出口每连接最多 8 条且总字节不超过该连接两份最大帧，含正在写的队首；额外的 KCP 收发窗与整包出口另算。`net_send` 只承诺**本地接纳**，临时无空间返回 Busy，后续 Writable 为合并提示，不保证下次一定成功。TCP 暂停读取；KCP 在事件槽或任务容量不足时不 `recv` 应用消息，继续处理有限输入、定时更新和其它会话。已经准入的一次读取仍可完成。每轮 UDP 至多接收 16 份，轮转各会话的有限输出；系统 WouldBlock 只丢本地整包，由协议重传。

存活 Running 实例的同一代连接必须先接纳 `Accepted`，再接纳 `Closed`。即使 socket 在首次通知前或回调中已经关闭，未消费的 `Accepted` 凭据仍占原槽，暂拒可以重试；物理关闭丢弃未分派的 Data，不滞留 socket 等待顺序。一旦 `Accepted` 已消费，`Closed` 不依赖普通任务容量或 Data 确认。停止 accept/关闭 socket、回收核心及字节缓冲不等待业务清理成功；锁外回调尚在借用的帧保留其额度至返回。owner 确认清理完成后调用 `net_release_closed(conn)`，此前连接槽不归还；原槽未换代时重复归还无额外作用。换代、错 transport 或非 owner 不能操作新连接。正常停止只进有限 Cleanup；Faulted 不进业务清理，两者均在 Cancel 后回收残余再 destroy。这份外部传输账本不负责 Gate 绑定、Watchdog 准入或成员协议；节点 TCP 的引导、授权与数据出口见[受管节点](cluster.md)。

## 受管原始 TCP 字节流

它不使用公共 `Hello`、ACE 帧或节点握手。部署者在具名原启动槽的 `[服务名]` 表内列出 `streams`，例如本机测试监听：

```toml
streams = [{ slot = 1, direction = "listen", address = "127.0.0.1:0", connections = 1 }]
```

拨出用 `direction = "dial"` 和部署者选定的非零端口。地址必须是明确数值 IP（非通配、非组播）；IPv4 映射的 IPv6 地址按所表示的 IPv4 复核，不做 DNS。`slot` 和 `connections` 为非零 u16，槽号在**本实例**唯一，不要求节点只有一个流 owner。插件只传槽号，不传地址；业务配置、来信、同角色／同名实例、动态子均不产生授权。默认空。Start 可以同步 bind 并取得真实端口；实际 accept／拨号只在 owner Running 且全清单成功发布后推进。内核 backlog 不等于插件接纳。

- **先留名额。** 每个监听端点从节点 `net_listeners` 留 1 槽；每个端点从 `net_connections` 留 `connections` 槽，拨号中也占用。端点间不互借。配置必须为原传输留下余量：连接槽及监听槽分别为原 TCP、KCP 各留一槽，配置了 `[peers]` 再各留一槽；这只是下限，多路原传输的峰值仍须用剩余配额算账，不把 `player_entry` 当成 Gate 角色；无原始流的配置不切分。每 owner 的原始连接预留之和从其 `task_slots` 划给协议驱动，至少还剩一个普通槽；该和再加本 owner 的原始监听数不能超过其 `control_slots`。每资源只留一份合并提示。没有新增应用级收发队列或 payload 副本，插件自有缓冲与内核 TCP 缓冲不是宿主受管字节或 RSS 承诺。
- **如何等待。** `listener.accept(protocol).await` 与 `ctx.stream_dial(slot, protocol).await` 各把同一连接及协议工厂交给原任务集。`protocol` 形如 `|stream| async move { … }`，只在实际保留的任务槽中取得流；两个入口返回成功只表示已连接并登记，不是协议成功。监听等驱动名额才试接纳，宿主尚无连接可取时不占驱动；拨号在首次推进 Connect 前取驱动名额，无名额返回 Busy、撤销尚未发起的拨号。未交付就取消或失败，临时占用随之归还。连接显式 close 后协议 Future 仍可异步收尾；原任务 Ready 或 Cancel 才归还它的驱动名额。普通 handler、常驻接纳循环自身的普通任务槽要另计。每次读写只提交 `min(传入长度, net_frame_bytes, payload_bytes)` 的前缀；每 driver 轮至多 `polls_per_turn` 次成功的流 poll 操作，原 Future poll 总数不变。单次 poll 不抢占受信插件 CPU。先在插件登记每方向最多一个 Waker，再在 host 锁外做非阻塞 I/O。反应器在有需求时等读／写；通知可能合并、可能再次 WouldBlock，绝不代替重试。普通业务槽满不屏蔽已接纳资源的结果或唤醒。
- **如何结束。** 非空读成功为 0 才是 EOF；短写只移动实际写入部分，没有等对端收悉的 flush。写半关闭后可继续读；I/O 失败不是 EOF。显式 close／drop 撤销本代（监听和已接纳流各自独立）。原 driver 之外不能操作 socket；Actor 的拥有型对象若在外部被丢弃，只能交回原 driver 回收。正式停止先撤准入，原 driver 释放监听、未完成的连接动作和已接纳 socket；这些原字节资源没有独立后台任务或需要普通 handler 消费的 Closed 队列。原网络／peer 任务照常等待退出；专用 Cancel 丢弃插件任务和 Waker，归还预留后由原库 destroy，不重开关闭期限。

当前仅为受权服务提供字节与生命周期，不提供 HTTP、PG、TLS 身份或公共网关。`sh tools/smoke-abi.sh` 另以独立库和自建回环验证两方向的未经分帧字节、任务饱和和收尾。

## KCP 的受支持域

[共享适配器](../kernel/transport/src/session.rs) 固定使用发布的 `kcp=0.6.0` 消息模式，未 fork，不关闭溢出检查。KCP MTU 1200，段头 24，MSS 1176；完整非空帧最多 `127 × 1176 = 149352` B，下一字节拒绝。UDP payload 还含 28 B 外层，最多 **1228 B**。先验整包（最多 50 段）的长度、conv、命令、窗口、时间、SN/UNA、分片关系和配置尺寸，才允许 `input`；`send` 前按 `wait_snd + ceil(frame_len/MSS)` 保守预留最多 256 个 MSS 槽。发送窗 32、接收窗 128、远端通告不超过 128；`rcv_queue` 和 `rcv_buf` 各受一窗约束。只观察核心输出的 SN 高水位来限制确认域，不自行确认、重排或重传业务数据。

会话时钟由建会话起的单调毫秒给出，范围 `0..86400000`（右开）；双方不比较跨机绝对时间。20 ms interval，保留拥塞窗，快速重传阈值 2；最大 12 次发送。计算时包括第 12 次退避的 `rto += rto/2`（初值至多 60000 ms）、120000 ms 窗口探测及平滑 RTT 中的乘法。每方向本代最多 100000000 个发送序号、累计输入最多 200000000 段，保留窗口与重传计数余量。超出域、idle 或死链终结旧代，不能截断/归零旧核心继续用。`check` 返回的是到下次更新的**时长**。

最多累计 96 个输入段才需强制排空 ACK，不因一次 `update` 就清账。超额前 `flush_ack` 后再 `flush`，把核心内最后最多一个 MTU 也送至有界整包出口；成功才重新累计。同步输出最多 32 个完整报文，满即按整报丢失计数，不部分写或回滚。

**复验**：`cargo test -p ace-transport --locked` 及加 `--release` 运行同一生产实现的算术/消息/ACK 边界；`sh tools/check.sh` 另行构建真实 owner 动态库与独立客户端，在回环验证监听、帧、输出、有限损耗/乱序/重复、跨会话进展及正常/故障收尾。默认 Gate 另由两个独立 CLI 同时走 Watchdog 准入、自动回复与 Close；这部分可单独执行 `python3 -B tools/player-smoke.py target/release`。构建前置与手动入口见 [README](../README.md)。有限测试未承诺网络故障下无限可靠、任意客户端兼容或生产鉴权。
