# ADR-0001: 下一代 Addax 管理端（`addax-server`）一体化架构纲领

- **状态**: 已采纳（Accepted）
- **日期**: 2026-12-27
- **适用分支**: `Addax` 仓库 `next` 分支

---

## 1. 背景与目标

随着 Addax Go 引擎（`next` 分支）核心列式引擎与 28+ 组内置纯 Go 插件（含 `addax-jdbc-bridge` 长尾数据源）逐步成熟，现有的 Java 版 `addax-admin`（Spring Boot + PostgreSQL）面临以下结构性痛点：

1. **数据源双份维护**：`addax-admin` 为实现连通性测试、表/字段元数据探测和配置校验，不得不在管控端单独维护一套数据库驱动与探测适配代码，每新增数据源需重复开发。
2. **部署与运行栈割裂**：引擎已做到单二进制、`CGO_ENABLED=0`、零配置开箱即用，但管理端仍强依赖 JDK 21 + PostgreSQL + 外部驱动目录，无法作为一体化离线采集套件交付。
3. **重型数据库协调成本**：当前多机分布式执行依赖 PostgreSQL 的 `FOR UPDATE SKIP LOCKED`、租约巡检与 `pg_advisory_xact_lock`（Database-as-a-Queue），同时引入了复杂的日志轮询与一次性回调 Token 机制。

### 核心目标

- **统一技术栈**：用 Go 构建下一代管理端 `addax-server`，逐步取代 Java 版 `addax-admin`，与 Go 版 `addax` 引擎共同组成完整的开箱即用离线采集套件。
- **数据源单一事实来源（Single Source of Truth）**：管控端直接复用 Addax 内置的数据源连接、认证（含 Kerberos/TLS）、驱动与 `addax-jdbc-bridge`，彻底消除双份数据源开发。
- **原生分布式与极简部署**：基于 Go 长连接实现 Master-Worker 分布式调度与实时日志流；默认内嵌 SQLite 零外部依赖开箱即用，同时支持外接 PostgreSQL。

### 明确边界（Non-Goals）

- **不做 `addax-server` 多活/高可用（HA）**：管控端定位为单活管理进程，离线采集具有明显波峰波谷特征，管控端重启不影响远端正在运行的采集作业；不引入 Raft / etcd 等复杂一致性组件。
- **不引入 PGlite**：PGlite 为 WASM 单连接方案，体积大、性能损耗高且无法常规运维，明确否决。
- **不将管理端打入 `addax` CLI 二进制**：保持纯引擎 `cmd/addax` 的零 Web 依赖、极小体积与干净攻击面。

---

## 2. 核心架构决策

### 决策 1：代码归属——合并入 `Addax` 仓库 `next` 分支（Monorepo）

- **决定**：`addax-server` 后端与前端代码统一合入 `Addax` 仓库 `next` 分支；原 `addax-admin` 仓库继续配合 `Addax` `master`（Java 6.x）维护 Java 4.x 稳定线。
- **理由**：
  1. Go 编译器禁止跨 module 导入 `internal/`。合并后，`addax-server` 与 `addax worker` 可直接导入 `internal/spi`、`internal/plugins`、`internal/config`、`internal/plugins/jdbcbridge`，无需将内部包强行暴露为对外稳定 `pkg/` API。
  2. `addax worker` 与 `addax-server` 共享通信协议与元数据模型，Monorepo 支持单 Commit 原子变更与端到端 CI 验证，彻底消除跨仓库发 Tag 同步摩擦。
  3. 同一 Release 流水线统一产出 `addax`、`addax-server` 与一体化 Docker 镜像，版本号天然对齐。

### 决策 2：二进制形态——双二进制（`addax` + `addax-server`），不拆第三个二进制

- **决定**：全套件仅提供两个二进制文件：
  1. **`addax`（数据面 + 远端代理）**：保留现有纯 CLI 采集执行能力（`addax <job.json>`），新增 `addax worker` 子命令作为远端执行节点常驻代理。
  2. **`addax-server`（控制面 + Web UI）**：独立管理端二进制；默认通过 `go:embed` 内嵌构建好的前端静态资源，同时支持 `--web-dir` 外挂目录覆盖（方便前后端分离部署或二次定制）。
- **单机零配置体验**：`addax-server` 支持内置本地 Worker 模式（`--local-worker=true`，默认开启），单机启动 `addax-server` 即可调度同机 `addax` 执行采集；需要横向扩容时，只需在远端机器拷贝同一个 `addax` 文件并运行 `addax worker --server ...` 即可加入集群。
- **为何不拆 `addax-worker`**：避免远端机器部署双文件与版本错配；`addax worker` 接到任务后直接 `exec.Command(os.Executable(), ...)` fork 自身执行，零路径配置；远端元数据探测也可直接在进程内复用内置插件。

### 决策 3：执行边界——控制面进程内复用，数据面子进程隔离

| 能力类别 | 调用方式 | 设计理由 |
| :--- | :--- | :--- |
| 连通性测试、库表/列元数据探测、插件配置校验、分片预览（`Plan`） | 进程内直接 `import` 调用（本机或经由目标网段 Worker 代理） | 零序列化开销、类型安全、100% 复用内置驱动与认证 |
| 实际数据采集执行（Data Path） | Worker 通过 `os/exec` 拉起独立 `addax` 子进程 | **故障隔离**（单任务 OOM/panic 不拖死 Server/Worker）；**生命周期解耦**（Server 重启不杀正在跑的作业）；**行为一致**（UI 与 CLI 执行完全等价） |

### 决策 4：分布式机制——Master-Worker 长连接取代数据库锁

- **决定**：彻底废弃“多实例共享数据库 + `FOR UPDATE SKIP LOCKED` + 租约轮询”模式，改用 **Server + Worker 双向长连接**（基于 Go 标准库 HTTP/2 + WebSocket 或 gRPC，保持 `CGO_ENABLED=0` 与低依赖）。
- **核心能力**：
  1. **注册与标签路由**：Worker 启动时主动连接 `addax-server` 注册身份、资源配额（最大并发槽位）与标签（如 `zone=finance`、`has-kerberos=true`、`has-dm-driver=true`），支持按数据源网络域/驱动能力精准调度与反向穿透防火墙。
  2. **远端元数据探测代理**：对于与 `addax-server` 网络隔离的数据源，Server 将 `TestConnection` / `ListTables` / `DescribeTable` 请求路由到对应标签的 Worker 执行并返回结果。
  3. **实时流式观测与控制**：Worker 实时流式回传子进程 stdout/stderr 与结构化进度指标（行数、字节数、速率），Server 边持久化边通过 SSE/WebSocket 推送给前端；支持秒级精准 `Cancel/Kill` 远端采集任务。
  4. **Server 重启对账（Reconciliation）**：`addax-server` 重启期间，Worker 本地子进程继续运行并暂存终态结果/尾日志；Server 恢复后，Worker 自动重连并上报当前活跃及待补报的 `execution_id`，Server 认领状态继续跟踪，做到重启对采集零影响。

### 决策 5：状态存储——默认纯 Go SQLite（WAL），可选 PostgreSQL

- **决定**：设计独立的 `internal/server/store` 持久化接口，仅使用标准通用 SQL（JSON 字段以文本存取，应用层 Go 结构体序列化，不再依赖 `jsonb_exists`、`SKIP LOCKED`、`pg_advisory_lock` 等 PG 专属方言）：
  - **默认引擎**：内嵌纯 Go SQLite（`modernc.org/sqlite`，已在 `go.mod` 中，保持 `CGO_ENABLED=0`），开启 `WAL` 模式与单写者串行化。由于全系统仅 `addax-server` 单进程写库，分布式调度不再经由数据库，SQLite 完全满足单 Server + N Worker 的生产并发需求。
  - **可选引擎**：PostgreSQL（`github.com/jackc/pgx/v5`，已在 `go.mod` 中），供已有企业 PG 备份与合规审计规范的环境使用。

---

## 3. 系统拓扑与仓库目录规划

### 运行时拓扑

```text
                      ┌─────────────────────────────────────────────┐
  Browser (Web UI) ◄─►│  addax-server (控制面 + 内嵌/外挂前端)        │◄─► SQLite (默认) / PostgreSQL
                      │   - 调度器 / 内存队列 / 告警 / RBAC / 契约   │
                      └──────────┬───────────────────────┬──────────┘
                                 │  HTTP/2 / WebSocket   │  (注册 / 心跳 / 派单 / 取消 / 日志流 / 探测代理)
                   ┌─────────────▼───────────┐ ┌─────────▼─────────────────┐
                   │ addax worker (本机/节点A)│ │ addax worker (隔离网段节点B)│
                   │ labels: default         │ │ labels: zone=prod,dm      │
                   │  ├─ 进程内 Introspector  │ │  ├─ 进程内 Introspector    │
                   │  └─ fork addax 执行作业  │ │  └─ fork addax 执行作业    │
                   └─────────────────────────┘ └───────────────────────────┘
```

### 仓库目录规划

```text
Addax/
├── cmd/
│   ├── addax/                  # 纯 Go 采集引擎 + `addax worker` 子命令（零 Web/DB/前端依赖）
│   └── addax-server/           # 独立管理端入口（HTTP API + 调度器 + 内嵌/外挂前端）
├── internal/
│   ├── spi/                    # 扩展 Introspector、PluginDescriptor 注册表
│   ├── plugins/                # 28+ 内置插件逐步实现可选 Introspector / Descriptor
│   ├── workerproto/            # Server ↔ Worker 共享通信协议（注册、派单、日志流、探测代理、对账）
│   ├── worker/                 # Worker 代理实现（长连接客户端、子进程管理、本地缓冲与重连对账）
│   └── server/                 # addax-server 核心实现
│       ├── store/              # 统一 Store 接口 + SQLite / PostgreSQL 实现与版本迁移
│       ├── scheduler/          # 内存调度器、Worker 池、标签路由、任务生命周期与对账
│       ├── catalog/            # 元数据探测编排（本地/远端 Worker 代理）、目标契约与 DDL
│       ├── domain/             # 采集定义/路由、字段映射、分区绑定、失败事实与错误中心
│       ├── alert/              # 多通道告警（企微/钉钉/飞书/SMTP/Webhook）、规则与静默
│       ├── auth/               # JWT、RBAC（admin/user/guest）与源级 OPERATE 授权
│       └── api/                # REST API + SSE/WebSocket 实时推送 + 静态前端托管
├── web/                        # 前端 SPA（复用并演进自 addax-admin/frontend）
└── docs/
    └── adr/
        └── 0001-addax-server-architecture.md
```

> **构建隔离约束**：`go build ./cmd/addax` 严禁依赖 `internal/server` 或 `web/` 静态资源；前端构建仅在构建 `cmd/addax-server`（或带 embed tag 时）触发。

---

## 4. 关键技术契约草案

### 4.1 `internal/spi` 元数据与插件描述扩展

在现有 [internal/spi/spi.go](file:///Users/wgzhao/code/personal/Addax/internal/spi/spi.go) 的 `Reader`/`Writer` 之外，新增可选接口与注册表，不破坏现有插件兼容性：

```go
// Introspector provides control-plane metadata discovery reusing the plugin's
// native driver, auth (TLS/Kerberos), and jdbc-bridge transport.
type Introspector interface {
    TestConnection(ctx context.Context, rawParam json.RawMessage) error
    ListSchemas(ctx context.Context, rawParam json.RawMessage) ([]string, error)
    ListTables(ctx context.Context, rawParam json.RawMessage, schema string) ([]TableBrief, error)
    DescribeTable(ctx context.Context, rawParam json.RawMessage, schema, table string) (*TableMetadata, error)
}

// PluginDescriptor describes plugin parameters for dynamic UI form rendering
// and static validation.
type PluginDescriptor struct {
    Name         string       // e.g. "mysqlreader", "hdfswriter"
    Kind         string       // "reader" | "writer"
    Family       string       // "rdbms" | "hdfs" | "olap" | "nosql" | "file"
    Capabilities []string     // e.g. "introspect", "split_pk", "ddl"
    Params       []ParamSpec  // field name, type, required, default, secret, description
}
```

同时支持在 `cmd/addax` 中顺手暴露 `addax inspect` CLI 子命令（`test-conn` / `tables` / `schema` / `plugin-schema`），兼顾 CLI 用户与自动化脚本。

### 4.2 Server ↔ Worker 通信协议（`internal/workerproto`）

使用一条认证后的长连接（Token + 可选 mTLS）承载双向消息帧：

- **Worker → Server**：
  - `Register`：节点 ID、主机名、版本、标签（`map[string]string`）、最大并发槽位、当前活跃执行列表（用于重启对账）。
  - `Heartbeat`：当前运行中槽位数、CPU/内存负载。
  - `ExecEvent`：任务状态变更（`started` / `succeeded` / `failed` / `cancelled`）、退出码、结构化进度指标（读/写行数、字节数、脏数据数、耗时）。
  - `LogChunk`：按 `execution_id` 分流的 stdout/stderr 日志块（带递增序号，支持断线续传）。
  - `InspectResult`：远端元数据探测/连通性测试的响应结果。
- **Server → Worker**：
  - `DispatchExec`：下发 `execution_id`、冻结后的 Job 配置快照、超时与环境变量/密文参数。
  - `CancelExec`：按 `execution_id` 终止指定子进程（先 `SIGTERM`，宽限期后 `SIGKILL`）。
  - `InspectRequest`：委托 Worker 在其所在网段执行 `TestConnection` / `ListSchemas` / `ListTables` / `DescribeTable`。

---

## 5. 相对 Java 版 `addax-admin` 的精简与资产保留

### 直接砍掉/大幅精简的部分

1. **独立数据源驱动与连接管理层**：废弃 `JdbcConnectionManager`、MongoDB 专用驱动、外部 `drivers/` 加载逻辑，全部由 Addax 内置插件与 `addax-jdbc-bridge` 承接。
2. **数据库分布式锁与队列轮询**：废弃 `FOR UPDATE SKIP LOCKED`、`claimed_by`/`lease_until` 抢占、孤儿执行清理任务、`pg_advisory_xact_lock` 与 `AlertDeliveryWorker` 数据库锁。
3. **回调汇报与日志文件轮询**：废弃 `JobReportTokenService`、`JobReportService` 回调端点与外部日志文件轮询读取，统一改为 Worker 流式上报。
4. **外部进程包装与路径探测**：废弃 `AddaxPluginLocator`、Shell 命令拼接与 JVM 参数管理。
5. **JPA/Spring 样板代码**：用简洁的 Go 分层与 `database/sql` 替代大量 Entity/Repository/DTO/Mapper。

### 必须完整保留并迁移的核心领域资产

以下领域模型（口径对齐原 `addax-admin/CONTEXT.md`）构成管控平台核心竞争力，分阶段完整迁入 `internal/server`：

- **采集定义与路由生命周期**：唯一路由标识、退役/恢复、停采/源停用、执行快照冻结。
- **目标端契约与表结构演进**：目标端族（HDFS / RDBMS）、平台管理 vs 外部管理模式、字段映射契约、分区绑定与 DDL 演进。
- **失败事实与错误中心**：分阶段失败归类、错误指纹聚合、与原始日志解耦的历史事实留存。
- **告警体系**：企业微信/钉钉/飞书/SMTP/Webhook 多通道、加密配置与发送测试门禁、告警规则、投递重试与静默窗口。
- **权限与审计**：`admin` / `user` / `guest` 角色、采集源级 `OPERATE` 授权与关键操作审计日志。
- **前端资产**：直接复用并逐步演进现有 `addax-admin/frontend`（SPA），保持界面与交互连续性。

---

## 6. 分阶段实施路线图

### M0：SPI 元数据层与插件自描述（底座）
- 在 `internal/spi` 定义 `Introspector` 与 `PluginDescriptor` 接口及注册表。
- 优先为核心高频数据源实现 `Introspector`：RDBMS 通用层（MySQL / PostgreSQL / Oracle / SQL Server / SQLite / ClickHouse / Doris / StarRocks / Greenplum）、`jdbcbridge`、Hive / HDFS、MongoDB。
- 在 `cmd/addax` 增加 `addax inspect` 子命令用于独立验证与 CLI 复用。
- **验收标准**：通过 `addax inspect` 可零配置完成上述主流数据源的连通性测试与库/表/列探测，并输出统一 JSON。

### M1：Worker 协议与最小控制面闭环（MVP）
- 实现 `internal/workerproto` 与 `addax worker` 子命令（注册、心跳、派单、取消、流式日志/进度、远端探测代理、断线重连对账）。
- 搭建 `cmd/addax-server` 骨架：SQLite WAL `store`、内置本地 Worker 模式、前端 `go:embed` + `--web-dir` 托管、REST API + SSE 实时日志流。
- 跑通最小闭环：配置数据源 → 探测表结构 → 生成 Job → 下发本机或远端 Worker 执行 → 页面实时查看日志与进度 → 取消/重跑。
- **验收标准**：单机双二进制零外部依赖启动；在另一台机器启动 `addax worker` 加入后可跨机调度；重启 `addax-server` 不中断远端正在运行的采集作业且重启后自动恢复状态跟踪。

### M2：核心采集治理能力迁移（对齐生产可用）
为控制单次变更规模并保证每个阶段均可独立验收，M2 拆分为 3 个顺序里程碑推进（REST API 面向 Go 控制面重新设计，无需兼容旧版 Java 接口形态）：
- **M2.1（底座与生命周期）**：在默认 SQLite WAL 基础上以统一标准 SQL 补齐可选 PostgreSQL `store` 后端；落地采集源停用、目标端族、采集定义唯一路由与生命周期（退役、恢复、表级停采、可采集表状态识别）、不可变执行快照、定时调度（Cron/日历）与补数（Fillback）批次管理。
- **M2.2（契约与表结构演进）**：落地字段映射（1-to-1 源列/目标列契约）、分区绑定（业务日期/固定值）、目标端契约校验（`MANAGED` vs `EXTERNAL` 模式）、源表结构变更记录，以及 HDFS/Hive 与主流 RDBMS 的 DDL 生成与演进。
- **M2.3（前端逐步迁移）**：逐步复用并适配 `addax-admin/frontend` 核心页面（采集源、目标端、采集定义与新增向导、字段映射、补数、实时 SSE 日志与 Worker 状态），对接 M2 REST API。

### M3：可观测、告警与安全治理（完整替代 Java 版）
- 迁移失败事实记录与错误中心（阶段分类 + 错误指纹聚合）。
- 迁移告警通道（企微/钉钉/飞书/SMTP/Webhook）、告警规则、投递重试与静默窗口。
- 迁移 JWT 认证、RBAC（`admin`/`user`/`guest`）、源级 `OPERATE` 授权、密文管理与操作审计。

### M4：套件化发布与旧版迁移
- 提供从 Java 版 `addax-admin`（PostgreSQL）到 Go 版 `addax-server` 的平滑数据迁移工具/指南。
- 完善 CI/CD 多平台静态构建（`addax` + `addax-server`）与一体化 Docker 镜像发布，正式接棒替代 Java 版 `addax-admin`。
