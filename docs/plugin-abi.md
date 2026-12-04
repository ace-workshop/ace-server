# 插件和本地消息边界

当前 native 插件 ABI 为 3，公共帧修订仍为 1：表布局、生命周期与本地所有权分别核对。表和消息见 `kernel/abi/src/native.rs`，一次性启动类型见 `kernel/abi/src/native/bootstrap.rs`，SDK wrapper 见 `sdk/src/service.rs`，本地所有权见 `kernel/local/src/lib.rs`。

## 装载：版本在入口和表头，不在 Rust 类型名中

abi_stable 的 ABI 3 常驻根 `ServiceModule` 可提供普通 `ServiceApi`、一次性 `BootstrapEntry`，或同时提供两者。宿主逐文件核递归布局、根版本、服务与描述表的长度／版本、方法声明和同方法 wire；另核入口表及函数与本根同一常驻映像。全组选定入口核完，才可能执行入口、构造或发号。旧根和新旧混装均拒绝；宿主和各薄库须成套重编，无运行中装入、热替换或卸载。`inspect-manifest` 只核表，不运行 Start 或证明就绪。

#### 一次同步 Rust 引导

`bootstrap` 选择 `libraries` 中的一份入口。只含启动入口的薄库用 `export_bootstrap!`；仅真实 `ServiceApi` 加入普通实现 registry。`BootstrapArgs` 借本次同步启动操作表，只能按配置名预留、封住原槽集合，再推进 Create、Prepare、Start。无消息源、服务 context、Actor、ticket 或后台任务。每步按原 slot 核阶段后才提交，耗尽的是该动作独立时限；Start 的时限延续到原 slot 认领。失败不推进下一动作，不交半表。入口不可留借用、跨线程使用或让 panic 跨边界。

#### 可选的本槽启动构造

参与启动管道交接的库使用 `ace_server_sdk::export_startup_input_service!(S)` 一并导出本版普通根和 `ace_service_create_startup_input_v1`。其共享类型是 `unsafe extern "C" fn(CreateArgs<'_>, i32, &mut *mut ()) -> Status`，薄库在编译时按此声明核对签名。额外整数只借这一次本槽匿名只读非阻塞管道，不是接管编号、通用 FD 服务或新的 `HostOp`。`CreateArgs.config` 永远是原业务字节，即使直接安全调用 `ServiceApi.create` 也没有管道能力。该构造本身不扩充普通表，也不提供 socket。它引用本版 `CreateArgs`，只能在同库普通根的递归布局已经相容后选择；V1 名称不表示兼容旧普通 ABI。

宿主从**同一常驻库句柄**取根，核当前普通 ABI、实现和绑定；对本槽所需的 v1 另以 `dladdr` 核根导出和函数的映像基址及文件。只调用本库按 v1 编译的函数，不全局找符号、不重开路径、不接依赖库的同名导出。名字、`build_id` 或映像归属不能证明任意机器码的签名；部署仍须信任并核对所装的构建产物。普通表不相容一律拒装；相容但没有 v1 的库仍可按原语义普通构造（包括只输出启动实表）。请求输入的槽缺相容 v1、归属不可证或构造失败时不回落，整次清单不交表，已起资源照常收尾。

显式本机启动器使用 `run-manifest <清单> <库目录> <原身份目录> --startup-table <私有目录中的新文件> [启动槽=继承读端 ...]`；不加选项不生成文件。父目录须属于本用户且组／其它用户无权，目的名不得已存在。每个选中槽用独立 `pipe()`，只传非阻塞、只读继承端（编号 ≥ 3），启动器独持写端；不用命名 FIFO、socket 或普通文件。成功发布才按本次原 key 取槽／实现／地址，锁外一次性写 `ACE-START/1`（小端 pid:u32、node:u16、boot:u64、count:u32，随后长度前缀 alias／implementation 及 address:u64），既不从活 alias 填项，也不包含动态子。实表不是权限；启动器先核实际 PID、node、boot、完整槽集和精确地址，接收者再独立复核本槽及本次固定边。

原槽 driver 在账本锁外借读端，直到**同步回调实际返回**才释放自己的 `File`，即使启动等待已退出。需要稍后读的库在回调内复制为自己的读端，不关闭、不保存借来的编号；同步构造不等管道数据。空输出只有在成功且非空时才成为句柄，必须是同库原表对应的同一具体 `S`。构造失败或可捕获 panic 在库内释放副本／临时状态并留空；取消期间构造成功也不得发布，原 driver 按原顺序 Cancel、回收并 destroy 一次，不延长硬期限。

`HostApi` 的 `startup_peer_check` 是一项独立的可选能力，不是 `HostOp` 新编号。`HostApi` 是根递归布局中的普通结构体，不是可任意追加字段的 prefix：缺少该字段的旧库／旧宿主不能与这版混装。布局相符后，SDK 在调用前再检查能力表存在且 `version == STARTUP_PEER_CHECK_VERSION`；缺席返回 NotReady，错版返回 Protocol，不调用不支持的入口。使用它的服务必须让本次启动失败，不能退回 `Select` 或普通订阅。`Select` 的目标阶段、返回表示以及普通消息权限不变。

`Control::Prepare(StartupTargets)`／`Control::Start(StartupTargets)` 只在该同步回调借用本次引导指定的确址；动态子不取得这些输入。`Context::check_startup_peer` 只在发布前查本动作的指定对象：Prepare 可查已 Created 的对象，Start 要求 Running。宿主检查双方实际描述表的方向、完整 wire 与非 peer 控制属性；可同时要求目标具备玩家入口授权、目标已订阅**当前实例**。没有角色标签，也不产生地址、token 或额外授权。Prepare 内可订阅本动作指定的未 Running 对端，但不可提前投递。

`ServiceApi` 只有 `create`、`on_message`、`on_control`、`destroy` 四个同步回调。`CreateArgs` 交给 SDK 的有实例绑定上下文、专用普通唤醒令牌、服务地址、节点启动身份、通告端点、服务配置和 `SdkLimits`（总任务数、其中的连接驱动预留、受管负载字节）。宿主只持有不可克隆、可迁移、不可共享的排他句柄。Future/Waker 和普通 Rust 服务状态不跨 ABI。普通回调 panic 使实例 Faulted；取消或析构 panic 则 fail-stop。受信库仍可能阻塞、abort 或违反 unsafe 契约，宿主不是沙箱。

#### 可选流表与整套升级

旧 `NetListen/NetSend` 处理完整应用帧，`PeerConnect` 建立指定 ACE 节点的受控链路，二者不能拨到原字节端点。新 `HostApi.streams` 是 `Option` 型常驻 `StreamApi`，只含表长、版本和一个有标签的同步操作入口。`SdkLimits.stream_tasks` 在原总任务预算内预留连接驱动，`Event::StreamReady(ResourceHandle)` 经原 `on_control` 通知。**三者都是普通根的递归布局变化**，不能只按指针大小、枚举大小或符号名判相容。

只有同版普通根可加载。loader 与 SDK 普通／专用构造在进入业务构造前核 `HostApi` 版本及表长、有界预留和存在的流表（`size == size_of::<StreamApi>()` 且 `version == STREAM_API_V1`）；错表为 Protocol，不调用它。相容表可缺流能力：没有驱动预留时照常普通构造，要此能力则 NotReady。表相容并不授端点，正式宿主对未授权槽仍返回 Denied。本槽启动管道仍单独选择同库 v1 导出，不用它传 socket 或变更流授权。部署按节点成套重编 host 与插件；没有旧根回退、混装或热换，公共帧、方法双摘要、地址均不变。

`Context::stream_op` 供直接处理同步回调的 `Service` 使用，`Actor` 不走这条无任务预留的入口。`StreamOp::Read/Write` 只借已初始化的切片到返回；`StreamResult` 返回状态、成功时的句柄或实际计数。Pending 是等待就绪／原预算，不是可发送的 RPC 终态。Actor 使用 `stream_listen`、带协议工厂的 `stream_dial`／`ManagedListener::accept`、`ManagedStream::poll_read/poll_write/poll_shutdown_write` 和显式 `close`，无需在本库构建 runtime。Waker、socket、Future、Tokio Handle 从不跨表。

## 哪些回调可进实例

| 阶段 | 允许的推进 |
| --- | --- |
| Prepare / Start 返回 Pending | 宿主按所属动作、资源 owner 和代次投递 `LifecycleEvent`（如监听成功／失败、peer 控制、timer、订阅或完成通知）；SDK 可用 `LifecycleReady(action)` 通知专槽，再以同动作、非零预算 `LifecyclePoll` 取得结果。事件接纳成功本身不结束初始化。禁止普通消息、Data/Accepted 和普通 Poll。 |
| Start 成功，待认领 | 仍禁止业务与普通别名查询。静态启动按原槽认领，动态创建按原 ticket 的 Claim 认领；全节点接纳另等发布。 |
| Running | 普通消息、事件和有界 Poll。`Context::wake()` 只用签发的普通令牌通知，不栈上重入；它不是生命周期完成。 |
| Stopping | `begin_stop` 关闭普通回调。`Cleanup` 只向 SDK 的 `on_cleanup` 交付单条 Closed、ResourceGone 或完成终结记录，不调度普通 handler Future。首次清理返回 `Faulted`（包括 wrapper 捕获的 panic）即停止交付剩余事件，由原 driver 按 Faulted 收尾；节点关闭遇到该故障不会报告正常退出。 |
| Faulted / 已取消 | Faulted 不再投递清理事件或普通回调，只走专用 Cancel。正常 Stop 或专用 Cancel 均至多执行一次插件取消；此时宿主可释放残余完成槽等额度，最后 drop 排他句柄，在原库 destroy 一次。遗漏显式取消时 Drop 仍兜底。 |

本机运行时在同一账本中关闭准入与 wake，并由独立停止通知唤醒唯一 driver。取消并等待所属 socket 任务退出、撤销会话后，正常停止只对账已保留的有限清理事件，Faulted 跳过它们；随后终结 pending、取消 timer，专用 Cancel 丢弃任务和 Waker，释放宿主残留，最后在原库 destroy。属于实际持有者的字节或稳定对象凭证不因为发送方已停止而提前回收。插件取消/析构再次 panic 是进程 fail-stop，不是一个可恢复的 RPC 错误。节点的[配置顺序与进程硬期限](architecture.md#部署与有界关闭)围绕这条实例收尾路径执行，不改变 native 表。

### 控制事件何时算交付

宿主在登记表中选定事件，**不持宿主锁**调用唯一实例，再结算原记录。`ResourceGone` 在接纳或取消前仍占订阅槽；`CreateReady` 被接纳才标为已通知，不代替认领；`Completion` 被接纳仍占完成槽，直到 `CompletionConsumed`（可在回调中同步归还）。暂拒须在取走对象或接纳字节前返回 `Busy`。未转移的结果留在原槽，等待本实例推进或唤醒再尝试；不重跑处理请求的 handler，也不靠循环试到成功。事件的其它非成功返回同样不是消费凭据；Faulted 不重投。无论普通 `Completion` 还是 `Cleanup` 中的完成回调首次返回 Faulted，仍在投递槽中的回复都由原 driver 保留，专用 Cancel 返回后才在账本锁外释放，随后 destroy。已取走的对象按实际持有者的生命周期析构，不从原槽重复释放。若在途记录被显式取消、消费或认领，回调返回时不会复活它。接收者自己停止时只做有限清理，不等它最终确认。

## 两个方向的消息与权限

- `HostApi::invoke(context, HostOp, slot)` 的即时结果是本次操作的接纳或错误。`Request` 返回的 pending、`ServiceCreate` 返回的 ticket、`CreateClaim` 取得的地址、`CompletionConsumed` 归还的完成槽不能互换。只读装载检查用的空宿主表对合法操作返回 NotReady；本机运行时使用另一张真实表，实现通用 TCP/KCP 监听和收发，并按绑定实例授予[节点控制原语](cluster.md)。`peer_admit` 的 Busy（含等待持久化）不是已准入，DataReady 另按本代双端状态通知。
- 方法声明区分收／发、玩家可调用、节点控制准入阶段、codec、请求／响应摘要、可选本地布局和各表示的成功响应上限。`Select` 不转移负载。请求用原非零 `timeout_ms` 与专用 reply token；宿主交付给被调方的 `timeout_ms` 是该次 pending **可用的剩余整毫秒**，不是最初请求时限。单向方法响应摘要为零，无期限、回复 token 或响应预留。本机受管 `ReplyPort` 仍在原接纳点起算；自然到期、等待可写的唤醒及额度释放仍按原规则，不要求本机管理适配器一定收到一份到期响应。
- `Reply::Success(Body)` 和 `Reply::Error(Status)` 共用同一 `HostOp::Reply` 和相应 `Event::Completion`。**空字节成功不等于无体失败**；错误不能带本地槽或字节额度凭证。可传错误为 Busy、TooSmall、Timeout、Stopped、Unreachable、UnknownMethod、Protocol、Panicked、Faulted、NotFound；`Pending`、`NotReady`、`Denied` 与未知码不能充作 RPC 回复。提交 `Error(Busy)` 与提交本身暂时返回 Busy 是两件事。响应上限取决于所选响应表示，而不是请求表示。
- 玩家入口只在受信的 native／内部消息中用 `Entry::Player { push_session }` 标记，请求和回复均为 Bytes。发送宿主按**绑定的调用上下文**核对 `player_entry` 授权并确定 source；目标在业务解码前拒绝未标为 client-callable 的方法。可选非零推送令牌由源 Gate 持有映射；目标可向该 source 调用角色推送方法，由 Gate 复核连接代次及当前绑定。它不是客户端自报的 session、RPC reply token，也不授予 `NetSend` 权限。公网帧不提供可信来源、入口标记或推送令牌。
- `IngressGrants` 按配置实例授权，不从角色名推导。同一节点只配置一个 `peer_control` owner。`PeerEvent::Control` 带宿主判定的连接阶段、实际方法和字节；loader 对照 owner 能力、方法方向、完整 wire 和准入阶段后才派发。`Connection` 携带 transport 和资源代次；`Context::net_listen/net_send/net_close/net_release_closed` 使用同一冻结表。Closed 以本代连接为清理凭据，未消费仍占连接槽；只许 owner 归还。实例/资源存活、owner、代次和权限仍须在宿主账本中裁决，不能信任插件自报或从网络 body 推导。
- `HostOp::Log(level, text)` 沿原借用文本入口。以 UTF-8 **字节**计，超过 4096 返回 `TooSmall`。0 为 Info（保持原 `actor[地址] 文本`），1 为 Warn（`actor[地址] Warn 文本`）；其他旧值仍按 Info 输出。地址取宿主绑定的实例，不从文本解析；文本换行与控制字符转义。调用返回不确认已写，满载按[宿主日志规则](architecture.md#部署与有界关闭)计丢。只传有限诊断，不记录凭据、原始请求或 SQL 参数；插件自己写标准流不受这条输出队列保护。

## 逐方向的所有权选择

1. 两端先比较方法、codec/修订/选项，以及**两个** wire 摘要。不兼容返回 Protocol，不试解码。
2. 仅同进程、本地方向声明存在、语义标识一致且真实布局双向兼容时，使用 LocalOwned。线路传输只能选 Bytes。请求与响应分别选择，raw 网关桥只接收字节响应。
3. Bytes 切片只在同步回调内有效。LocalOwned 可通过唯一可变槽交接；拒绝前不取走，取走后发生 panic 也不因错误码再释放一次。接收方只能在持有对象时按验证匹配的类型借用。不能对任意普通 Rust 类型使用此路径。
4. DTO 本体及递归拥有的容量按表示计费，固定队列/信封开销另算。额度凭证随对象移动，先在原模块析构值，再归还宿主凭证。成功字节负载若移交给任务，`charge_token` 随之持有，和完成槽分别归还。本地及受管端口的非空 Bytes 输入、向本地 caller 交付的非空 Bytes 回复，都在请求／发送接纳时备好独立凭证。不为本地对象、空字节或无体错误激活字节 loan；拒绝整组预留不消耗未签发的 RPC 编号。没有端到端零拷贝承诺；测试中的字符串与向量在构造和转换时可分配。

## 服务端编写：一个方法，两方向各自选择

`Service` 仍可直接处理四个 native 回调。普通异步服务实现 `ActorService` 并导出 `export::<Actor<S>>()`：实例状态用 `State<S>::with` 短同步访问，不返回 guard，不把 `&mut S` 留给 Future。`Incoming::source` / `entry` 是受信信封元数据；用 `Incoming::handle` 解包、await 业务并自动 reply，单向使用 `receive`。`Actor` 在取输入前检查任务槽；`Handler` 必须拥有所有权、`Send + 'static`。每个 SDK 任务只在自己的就绪记录出队后才 poll，重复 wake 可合并，预算计数实际 `Future::poll` 次数而非聚合流的一次 drain。

可选的 `ActorService::running(State<Self>)` 只在首次有任务容量的**普通 Poll** 调用；返回的至多一份拥有型任务由同一任务集推进和取消，不是新的 native 回调，也不代表全清单已经发布。本机固定边夹具用它等待一次性交接；绝不在同步 create/Start 阻塞或在停止后恢复。普通 `ServiceApi.create` 对任意配置字节都不取得读端；经[专用构造](#可选的本槽启动构造)取得副本的服务可用 SDK `StartupInput` 在原 driver 非阻塞读取（至 EOF，最多 4096 B／30 秒），完成、拒绝或取消后释放，不续装。

[中性实库模型](../tests/fixtures/model/src/runtime.rs) 的 `CMD` 分支使用下列接法（方法、DTO 及预算来自该夹具，省略其它命令）。状态与入站值由 SDK 移交：先在 `State::with` 内取所需的拥有值，再返回 `Incoming::handle` 生成的任务；第一个 `?` 是即时接纳，`await?` 才取得该次下游 RPC 的唯一结果。

```rust
fn handle(state: State<Self>, msg: Incoming) -> Handler {
    let ctx = state.with(|s| s.ctx.clone());
    msg.handle(CMD, move |q| async move {
        let dst = ctx.resolve("echo")?;
        let r = ctx.call(sample(100 + q.0 as u32, C), dst, input(27), 2000, 1024)?.await?;
        Ok(Word(r.id))
    })
}
```

接收方法用同一 `RpcMethod` 的 `descriptor()` 注册，发送方向也须声明。`async move` 可继续拥有 `State`，但只能用短 `with` 片段读写，不能跨 `.await` 借用其中状态。任务占本实例槽而非阻塞整个 mailbox；满槽请求可为 Busy，不进入 handler，单向队首可由 host 保留到容量恢复。停止时原 driver 的 Cancel 丢弃未决任务和唤醒；不会再 poll 这些 Future，也不保证下游已执行的动作被撤销。编解码、任务对象、Waker 或捕获的 panic 都不穿越 native 回调。

`Context::call`（同步接纳与返回的 Future）和 typed `send` 的 Rust 错误为 `TypedRpcError`：`Codec(CodecError)` 保留本库的具体原因，如预发送编码失败、成功响应的本机解码失败；`Status(Status)` 表示稳定状态，包括响应预留 `TooSmall`。`Incoming::handle` 的业务 Future 返回 `Result<R, TypedRpcError>`，可用 `?` 继续传播，也可用 `Err(Status::BUSY.into())` 返回合法业务终态。自动回复只在本节点记录 codec 错误枚举和方法键，对端收到无体 `Protocol`；不提交部分编码输出，也不让错误对象跨库。raw API 仍只返回稳定状态。

需要沿用上层期限时，在同步 `ActorService::handle` 接纳时取得 `Incoming::deadline()`（单向为 `None`），保留到首次 poll 和后续等待；不从解码、首次 poll 或重试时重新起算。把它与依据可信请求预算、部署上限在本机接入点锚定的各截止取最早。`Context::call_until` 在 typed 选路／编码前接收这个本机 `Instant`；在准备 raw 字节前也要保留该截止，再用 `Context::raw_call_until`（同时受 `Outbound.timeout_ms` 的相对上限约束）。两者在原提交前再次量余量，不足 1 ms 不提交；已经接纳的 Future 也不从晚 poll 重算。只有向下取整且非零的相对值过表，类型和回调不变；`call` / `raw_call` 的相对参数接口继续可用。使用 `Incoming::handle` 时首次 poll 过期不启动 handler；`handle_on_accept` 的同步启动仍由原接纳栈执行，期限不抢占已经运行的同步片段或异步业务。下游仍须用同一截止约束自己的后续步骤。

`RpcMethod::send` / `Context::send` 是 typed 单向路径。`Context::raw_call` / `raw_send` 转发已有字节，不把 raw 转发变成 codec 探测。`Managed<T>` 与 `ManagedBytes` 可跨 await 持有负载；框架凭据跟随值而不是完成槽，`FromLocal` 的普通 DTO 转换可能复制字段。drop 已提交调用不发远端 cancel；原期限、自然回复或停止仍负责唯一终结。`create_service(...)?` 返回的 Future 如果尚未向调用方交付地址，drop 会作废 ticket；不要把管理结果就绪当作已发布。调用者可用 `ctx.create_service("child")?.await?` 按固定配置或同名实现认领地址；不会继承原槽资源或 V1 输入。插件仅可 `HostOp::ServiceStop(ctx.address().bits())` 自停（接纳不代表已 destroy）；本机控制方可用 `Node::stop` 按精确地址等待终态。`send`／`call` 也可传本机别名：先同步查一次 Running 地址，随后只提交到该地址，不重解析。详见[实库使用示例](../tests/fixtures/model/src/runtime.rs)。

### 未来 C/C++ 同步适配（仅设计）

- 未来另行批准的 C 入口须显式核对版本、表长和所需能力，拒绝不匹配，不把现有 Rust `abi_stable` 类型或 ABI 3 当作可直接调用的 C 表。保留同步 `create`、`message`、`control`、`destroy` 四种职责；宿主与实例各用 opaque handle，caller 身份从绑定的宿主句柄取得。
- 入参借用指针与长度只在本次调用内有效。要跨回调持有则复制入本模块或按本版显式转移；移交的字节要指定原所有者及配对释放动作，由原分配方释放，不能混用分配器。拒绝不转移，已经转移的只由实际持有方释放一次。错误只返稳定状态；C++ 异常、Rust panic、Future/Waker 等不得跨界。
- 每实例仍由唯一 driver 串行推进。停止先撤普通接纳，再由原 `control(Cancel)` 同步丢弃该实例自有的未决任务/就绪，再归还宿主剩余资源并 `destroy` 一次；不得在取消后恢复，不得从另一个线程抢占析构。不提供新事件循环、头文件、C/C++ 库或互操作验证。

`sh tools/smoke-abi.sh` 重建并实际装载薄服务和测试策略库，检查错版本、受控事件推动 Pending、停止时不恢复普通 Future、取消与最终析构的分界。另用独立 caller/echo 库验证真实的逐方向 codec 次数、Busy/取走后 panic、发送者先停与对象额度。底层 ABI 试验的受控通知不等于网络验收。同一入口另外使用真实 runtime 及分别构建的 caller/echo 测试延迟 RPC、受管字节、额度与故障；有限入口测试不是 socket、成员准入或跨节点 RPC。同一脚本另起一个真实节点并在独立 owner 实库与纯客户端之间运行[双传输回环](transport.md)。
