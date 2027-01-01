# AGENTS.md (`next` Branch — Addax Go Engine & Control Plane)

## 概述

当前分支（`next`）是 Addax 的下一代 Go 离线批量采集引擎与内置控制台，与 `master` 分支的 Java 6.x 稳定版并行维护。仓库包含两个核心二进制及嵌入式前端：

- `cmd/addax` — 纯离线采集引擎与 Worker 客户端（`addax worker --max-slots 20`）；**严禁依赖 `web/` 或 `internal/server/`**（`go-ci.yml` 强制校验）。
- `cmd/addax-server` — 单控制面服务（`internal/server/{store,scheduler,api}`），提供 WebSocket Worker 调度、REST API、SSE 实时日志、Schema/DDL 演进、告警、RBAC/审计、日切与交易日历、数据洞察、历史清理及 `-tags embed_web` 嵌入式控制台；启动时自动发现同目录的 `addax` 二进制。
- `web/frontend` — React 19 + TypeScript + Vite 7 + Tailwind CSS v4 + shadcn/ui 控制台（详见 [web/frontend/AGENTS.md](web/frontend/AGENTS.md)）。

## 通用偏好

- 用中文回复，代码注释用英文，注释写 why 不写 how。
- 简洁直接，不要多余总结和解释。
- 直接写代码，不需要每次确认后再生成。
- 涉及业务语义时优先对齐 `../addax-admin` 既有逻辑；UI/API 适配当前 Go 控制面与 React/shadcn 体系；文档与迁移说明同步维护在 `../addax-docs`。

## 构建、检查与测试

### Go 引擎与控制面

```bash
gofmt -l cmd internal
go vet ./...
go test -race ./...
go build -o bin/addax ./cmd/addax
go build -o bin/addax-server ./cmd/addax-server
```

### Linux x86_64 静态交叉编译

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/addax-linux ./cmd/addax
```

含嵌入式前端的发布归档由 `.github/workflows/release.yml` 构建（`web-build` 注入 `VITE_APP_VERSION` 后，四平台矩阵使用 `CGO_ENABLED=0` + `-tags embed_web` 编译 `addax-server`）。

### 前端（`web/frontend`）

```bash
cd web/frontend && npm test && npm run build
```

### 运行约束

- **禁止**在本地启动 Docker / 容器运行时或搭建本地 E2E 环境；运行时与 E2E 校验交由 CI 或独立验证环境。
- **禁止**修改或提交未跟踪的 `data/` 目录。

## 架构约定与关键约束

### 1. 边界与配置

- **明确边界（Non-Goals）**：聚焦纯离线批量与单机高并发；不做 CDC / 流批一体，不做分布式集群调度。
- **引擎配置优先级**：`CLI 参数 > Job 文件 > conf/core.json > 内置默认值`。加载有效项（`common.column.*`、`speed`、`byteCapacity`、`reportInterval`、`parallelism`、`core.server`），忽略已废弃的 `entry.jvm` 与旧队列/轮询参数；`-p` 变量与 `${var}` 占位符由 Go 原生解析，禁止经 shell 二次展开。
- **纯静态优先**：核心引擎、控制面与内置原生插件必须保持 `CGO_ENABLED=0` 可交叉编译；强依赖 CGO 或 Java SDK 的长尾数据源通过外部进程 / 共享 JDBC Bridge 接入。

### 2. 数据引擎约定

- **列式批与有界内存**：数据在 `internal/columnar` 以连续列式 `Batch` 流转，经 `BoundedPool` 复用并形成端到端背压，避免热路径逐行堆分配。
- **时间与时区语义**：列式时间字段统一以 `int64` 微秒（`UnixMicro`）存储；严格区分 `TypeDate`、`TypeTimestamp`（naive 墙钟微秒）与 `TypeTimestampTZ`（UTC Instant 微秒），统一以 `.UTC()` 读写，禁止依赖宿主机 `time.Local`。
- **动态分片与断点续传**：Reader `Plan()` 产出确定性 Split，经共享队列动态抢占消费；分片完成原子持久化，支持 `--resume` 幂等续传。
- **RDBMS `Plan()` 超时与回退日志**：分步/分表隔离超时上下文（默认 `planTimeout=60s`、`defaultInitTimeout=15s`）；元数据探测/查询报错必须 Fail-Fast，增量占位符 `__max__<col>` 回退默认过滤条件时必须显式输出 `WARN:` 日志并持久化到执行日志（透传 `InitialLogSeq` 防止 Worker `seq` 主键冲突）。
- **默认 Fail-Fast**：禁止静默吞错退出 0，错误必须显式暴露。

### 3. 控制面与存储约定（`internal/server`）

- **双数据库兼容**：`internal/server/store` 的 SQL 与幂等迁移必须同时兼容 SQLite（WAL，单写连接）与 PostgreSQL（`pgx/v5`）；使用 `s.exec` / `s.query` / `s.queryRow`（自动 `rebind`）及标准 `ON CONFLICT (...) DO UPDATE SET ... = excluded.*`，禁止写死单方言语法。
- **统计与洞察去重口径**：不维护独立 `etl_statistic` 表，直接基于 `executions`（复用 `idx_executions_bizdate_stats`）按 `(collection_id, biz_date)` 去重取最新一次成功执行；补数（`fillback`）回写到对应 `biz_date` 同样计入已采集。
- **状态机、待派发队列与自动重试**：
  - 定时调度遇满槽、无在线 Worker 或源级 `maxConcurrency` 上限时必须落库 `pending` 待派发记录（去重防重复入队），由 `PromotePendingExecution` CAS 原子推进。
  - 定时任务首次从非终态转为 `failed` 且扣减后 `retry_count > 0` 时按指数退避（`30s -> 1800s`）自动重试；手工、补数、重跑与取消任务不自动重试且不扣减 `retry_count`。
  - `applyExecEvent` 必须保留 `if !wasTerminal` 守卫，防止重复/重放终态事件双重扣减槽位、重复告警或重复入队重试。
- **Worker 并发与权重**：已移除旧 `CONCURRENT_LIMIT`；统一由 Worker 启动参数 `--max-slots`（默认 `20`）控制物理槽位，再经系统配置 `NODE_WEIGHTS`（按主机名/Worker ID，范围 `[0.0, 1.0]`）动态计算 `effectiveSlots = max(1, floor(baseSlots * weight))`。
- **日切与每日汇总**：
  - 业务日期/切日时区由 `CalendarService` 统一管理（`SWITCH_TIME` 默认 `16:30`，`TIMEZONE` 默认 `Asia/Shanghai`）。
  - `DAILY_SUMMARY` 每日汇总告警必须在 `daycut.go` 的 `RESET_FLAGS` **之前**同步触发（仅非手工切日），并按 `daily-summary:<bizDate>` 去重、跨自然日/交易日每表最多计入最新一天以防周末双算。
  - 交易日历外部同步（`refresh-trade/{year}`）：官方 `SSE` 数据权威增删，异常降级规则**只增不删**并附 `warning`。
- **类型映射字典 `2011`**：仅作用于 HDFS/Hive 目标端（60s TTL 缓存，变更即失效），未命中时回退内置默认映射。
- **数据洞察（`/api/v1/insights`）**：有效表口径固定为「源启用、表未停采、未退役」；缺采优先屏蔽趋势类异常；未覆盖的 `WORK_DAY`/`TRADE_DAY` 日历仅输出告警不误报缺采；`insight_acks` 按 `(collection_id, anomaly_type)` + 到期业务日期自动恢复。
- **保留策略默认值**：
  - `job_snapshot_json`：每表/独立任务保留最近 `30` 条（`--snapshot-retention-count` / `ADDAX_SNAPSHOT_RETENTION_COUNT`，每日 `02:40` 清理）。
  - `execution_logs`：保留 `180` 天（`--log-retention-days` / `ADDAX_LOG_RETENTION_DAYS`，每日 `03:15` 清理）。
  - `failure_facts`：保留 `365` 天（`--failure-retention-days` / `ADDAX_FAILURE_RETENTION_DAYS`，最小保护 `30` 天，每日 `03:40` 清理）。

### 4. 安全与可观测约定

- **凭据加密（Opt-in `SecretBox`）**：位于 `internal/server/store/secret.go`（AES-256-GCM `enc:v2:` + 双密钥轮换）。未配置 `ADDAX_SECRET_KEY`/`--secret-key` 时为 passthrough；配置后在 store 边界透明加解密 `datasources.config_json`（密钥缺失/错误必须 Fail-Fast，绝不把密文当明文返回）。状态与轮换通过 `GET /api/v1/system/encryption-status` 和 `addax-server rotate-secrets` 完成。
- **执行快照脱敏与隔离**：`Execution.JobSnapshot` 禁止在列表/详情接口序列化（`json:"-"`）；读取受 `requireSourceOperate` 保护并写审计日志；落库前递归脱敏为 `[REDACTED]`，重跑时从实时配置回填。
- **认证与会话吊销**：默认密码登录强制 `mustChangePassword=true`（拦截业务 API 返回 `403 PASSWORD_CHANGE_REQUIRED`）；`POST /api/v1/auth/logout` 持久化吊销 `jti`（`revoked_tokens`）；账号变更通过 `auth_version` 原子吊销旧会话。
- **日志与审计**：后端接口与关键状态流转统一输出结构化前缀日志（`INFO:` / `WARN:` / `ERROR:`）；变更类与敏感读取操作必须调用 `s.recordAudit(...)` 并正确执行 RBAC（`requireAdmin` / `requireSourceOperate`）。

## 架构与设计宗旨

- 从第一性原理解构问题 — 先明确什么是必须的，再决定怎么做。
- 警惕 XY 问题 — 多角度审视方案，先确认真正要解决的是什么，主动提出替代方案。
- 解决根本问题，不要 workaround — 如果现有架构不支持，重构它。
- 质疑不合理的需求和方向 — 发现问题立刻指出，不要等用户问才说，不要奉承或无脑赞同。

## Git、PR 与 Commit 规范

- **分支与 PR**：单个功能/修复独立分支（`feat/<topic>` / `fix/<topic>` / `test/<topic>`），PR 面向 `next` 分支，标题与正文使用英文并遵循 `.github/pull_request_template.md`。
- **Commit Message**：格式 `<type>(<scope>)!: <subject>`，由 `.github/scripts/lint-commit-msg.sh` 强制校验（`core.hooksPath=.githooks`）：
  - 标题必须使用英文；`subject` 用祈使句现在时。
  - 单个 commit 只做一件事，禁止混入无关改动。
  - `feat`/`fix`/`refactor`/`perf` 必须写 `why:` / `what:` / `impact:` 三行，描述紧跟冒号后同一行内。
  - 常用 scope：`core`、`docs`、`build`、`ci`、`deps`、`e2e`、`plugin-<name>`。
- **GitHub CLI 提示**：使用 `gh issue comment` / `gh pr create` 且正文含反引号时，必须使用 `--body-file`，避免 shell 误展开。

## Release Notes 规范

- 所有发行说明文件（`release-notes/<version>.md`）与 GitHub Release 正文必须采用**中英文双语**，与 Java 6.x 发行规范保持一致：上半部分为完整英文说明，中间以 `---` 分隔，下半部分为完整中文说明（标题格式 `# Addax <version>（中文版）`）。
