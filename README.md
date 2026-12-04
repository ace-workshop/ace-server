# ace-server

Rust Actor 服务端。三个内置服务分别负责玩家路由（Gateway）、准入／会话（Watchdog）和单 seed 成员目录（Cluster）。同一 Gate 同时接 TCP 与 KCP；业务 RPC 可在本地转移布局兼容的稳定对象，跨节点走 host 间 TCP 直连。宿主只在启动时装载同版受信库，由一份预编译 Rust 引导创建原启动槽。运行中可从已装载实现创建普通实例、停止自身，不支持热换库。另有按原启动实例和端点槽授权的[受管原始 TCP 字节流](docs/transport.md#受管原始-tcp-字节流)；默认清单不开放它。它不是 HTTP 服务、数据库服务、生产鉴权或裸 UDP 游戏接口。回环不是跨实体机性能证明。

## 构建与运行

从本仓独立工作树的根目录运行，需 Rust 1.98.1、系统链接器和 Python 3.9+。Cargo 按本仓锁从 crates.io 和[固定的公开序列化依赖](https://github.com/ace-workshop/ace-serialize/tree/4a18e69aef27d79c155a30bec4b13abb16c635b2)构建；无需相邻仓、私有缓存或路径覆盖。

```sh
cargo build --workspace --release --locked
host=target/release/ace-server-host
"$host" inspect-manifest config/server.toml target/release   # 核验真实库，不发号、不开端口
work=$(mktemp -d)
"$host" provision-new 1 "$work/identity"                    # 仅为此前未用的演示节点
"$host" run-manifest config/server.toml target/release "$work/identity"
```

默认清单需要回环 TCP 44001 空闲。等待「清单实例已发布」，将同一 `gate-listen Tcp` / `gate-listen Kcp` 行中的实际 `IP:port` 分别赋给 `TCP_ENDPOINT` / `KCP_ENDPOINT`，在另一终端运行：

```sh
target/release/ace-test-client player-tcp "$TCP_ENDPOINT"
target/release/ace-test-client player-kcp "$KCP_ENDPOINT"
```

两条路径均经过同一 Watchdog 的 demo 准入，收到样例业务 handler 的一份关联自动回复。`example.player` 是夹具，不是第四种内置。已投产的身份目录不得重置、回滚或复制；重启只用 `run-manifest`。向**该 host PID** 发送 `SIGTERM` 即按清单有界收尾；默认发布后输入字节或 EOF 也会停止。进程管理器关闭 stdin 时可配置 `stdin_stop = false`。Actor 日志与宿主关闭记录有界异步输出；应同时收集 stdout 和 stderr 来观察发布及收尾。别名、期限、日志丢失计数和强制失败见[部署与关闭](docs/architecture.md#部署与有界关闭)。

## 验证与扩展

```sh
sh tools/check.sh                 # Linux/macOS 共用：标准 Cargo 门、依赖方向、release 实库和回环
sh tools/smoke-abi.sh             # 仅直接集成：ABI、调度/RPC、TCP/KCP、受管原字节、多节点、默认玩家和 SIGTERM
python3 -B tools/role-smoke.py     # 可独立从空 target 构建；含上项，另逐库替换／策略／整组 codec
results=$(mktemp -d)
python3 -B tools/measure.py --results "$results"   # 可选：同机 Actor 和队列对照，不是 CI 速度门
```

native [ABI 3](docs/plugin-abi.md#装载版本在入口和表头不在-rust-类型名中) 须成套重编 host、启动薄库和服务库；公共帧仍为 1。`inspect-manifest` 不执行入口。若有已核来源的同平台 ABI 2 实库，可为 `tools/check.sh` 或 `role-smoke.py` 设置 `ACE_BOOTSTRAP_ABI2_LIB`，只用于旧根与混装拒绝；没有该实物时不报告这一项通过。

`sh tools/smoke-abi.sh` 也用独立库验证本机 API → ACE 固定边。测试启动器读本次发布的实表，仅向 `a-app`、`a-third`、`a-admin`、`a-kv` 的私有 V1 管道各写一次该槽所需的边，完整 EOF 核过后才安装。`services/api` 提供固定出站边；调用方仍须先完成认证。薄库 `ace_service_api`、`example.player` 的 `api-entry` feature 和 `tests/fixtures/api-entry.toml` 只是离线夹具装配。这套四槽清单不进入默认配置，不开放 HTTP/TLS、认证或 PG，也不验证 HTTP 状态；中性整数与探测序列不属于通用 API。

`ace-api/http1` 是另行选编的[单连接适配](docs/architecture.md#可选的-http1-固定边适配)，不改变原四槽夹具。I 的 API 夹具另选 `ace-service-api/mac-mtls`，仅在原受管槽和当次 V1 固定边具备、测试签发材料核验后绑定直接 mTLS。没有默认端点、公共鉴权或明文回退；编入 feature 本身不授予能力。

可选的 [`ace_service_pgsql` 固定下跳](docs/architecture.md#可选的-kv--postgresql-固定边)用独立 PG 薄库和启用 `pgsql` 的 KV 夹具，支持同机及固定双节点装配，不替换原四槽回归。标准门检查薄库实际装载和依赖方向，不启动 PG 变体、不拨数据库。[Mac 见证入口](tools/p2_i_mac_smoke.py)是专用回环夹具，不进入标准门；仓内没有可直接连接的配置、凭据或身份。装配能力和脚本不代表当前版本已实跑受保护的 TLS/PG 组合；迁移、池/事务、双实体机等实物结果按所测版本另行取证。

实测有意触发可捕获的 panic 和仅针对受控子进程的 fail-stop，以断言和整条命令的退出码判断。`CARGO_TARGET_DIR` 可选择独立构建目录；`role-smoke.py --results <已有目录>` 保留各实际清单、进程日志和产物摘要。共享 runner 的结果只代表该次提交／平台，不代替指定机器验证。

| 入口 | 用途 |
| --- | --- |
| [架构](docs/architecture.md) · [需求与非目标](docs/requirements.md) | 系统图、Actor 调度、玩家准入、运行范围及测量条件 |
| [实例与本地消息](docs/plugin-abi.md) | native 契约、create/stop、两方向选路与所有权 |
| [替换与 codec 装配](docs/architecture.md#替换与-codec-装配) | 只换一个角色、只换策略，或重编匹配的服务和客户端 |
| [传输](docs/transport.md) · [动态节点](docs/cluster.md) | 双协议、预算、地址持久化、回环命令与故障边界 |
| [开发约束](AGENTS.md) | 本仓写域、依赖与验证要求 |

本仓是一个 Cargo workspace：`kernel/` 为通用 host／ABI／稳定对象及原生传输，`services/` 提供默认引导、三个角色的实现、协议和薄入口，`sdk/` 与 `protocols/` 分别为插件适配与共享契约。host 不链接具体角色或 codec。组合仓以正式组件提交做 gitlink；本仓独立维护锁。
