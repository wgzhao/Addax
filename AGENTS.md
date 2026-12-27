# AGENTS.md (`next` Branch — Addax Go Engine)

## 概述

当前分支（`next`）是 Addax 的下一代 Go 离线批量采集引擎，面向**纯离线批量、单机高并发（数十至上百并发任务）**场景，与 `master` 分支的 Java 6.x 稳定版并行维护。

## 通用偏好

- 用中文回复，代码注释用英文，注释写 why 不写 how
- 简洁直接，不要多余总结和解释
- 直接写代码，不需要每次确认后再生成

## 构建与测试

### 本地编译与检查

```bash
gofmt -l cmd internal
go vet ./...
go test ./...
go build -o bin/addax ./cmd/addax
```

### Linux x86_64 静态交叉编译

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/addax-linux ./cmd/addax
```

### 运行任务

```bash
./bin/addax <job.json>
```

## 架构约定与关键约束

- **明确边界（Non-Goals）**：聚焦纯离线批量与单机高并发；不做 CDC / 流批一体，不做 Schema 演进（交由 `addax-admin`），不做分布式集群调度。
- **配置与兼容约定**：单二进制零配置开箱即用，优先级为 `CLI 参数 > Job 文件 > conf/core.json > 内置默认值`。存在 `conf/core.json` 时加载有效项（`common.column.*`、`speed`、`byteCapacity`、`reportInterval`、`taskGroup.channel`、`core.server`），忽略已废弃的 `entry.jvm` 与旧队列/轮询参数；`-p` 变量与 `${var}` 占位符由 Go 原生解析，禁止经 shell 二次展开。
- **纯静态优先**：核心引擎与内置原生插件必须保持 `CGO_ENABLED=0` 可交叉编译；强依赖 CGO 或 Java SDK 的长尾数据源通过外部进程 / 共享 JDBC Bridge 接入，不污染主二进制。
- **列式批与有界内存**：数据在 `internal/columnar` 以连续列式 `Batch` 流转，经 `BoundedPool` 复用并形成端到端背压，避免热路径逐行堆分配。
- **时间与时区语义**：
  - 所有列式时间字段统一以 `int64` 微秒（`UnixMicro`）存储（支持 BC 至 9999 年且无微秒截断）。
  - 严格区分 `TypeDate`、`TypeTimestamp`（naive 墙钟微秒）与 `TypeTimestampTZ`（UTC Instant 微秒），统一以 `.UTC()` 读写，禁止依赖宿主机 `time.Local`。
- **动态分片与断点续传**：Reader `Plan()` 产出确定性 Split，经共享队列由多协程动态抢占消费；分片完成后原子持久化状态，支持 `--resume` 幂等续传。
- **默认 Fail-Fast**：禁止静默吞错退出 0，错误必须显式暴露。
- **测试要求**：核心引擎与各插件应逐步补齐 `go test` 单元测试，并复用 `e2e/` 套件做端到端回归验证。

## 架构与设计宗旨

- 从第一性原理解构问题 — 先明确什么是必须的，再决定怎么做
- 警惕 XY 问题 — 多角度审视方案，先确认真正要解决的是什么，主动提出替代方案
- 解决根本问题，不要 workaround — 如果现有架构不支持，重构它
- 质疑不合理的需求和方向 — 发现问题立刻指出，不要等我问才说，不要奉承或无脑赞同

## Commit Message 规范

格式 `<type>(<scope>)!: <subject>` 由 `.github/scripts/lint-commit-msg.sh` 强制校验（本地已通过 `core.hooksPath=.githooks` 生效）：

- 标题必须使用英文；`subject` 用祈使句现在时。
- 单个 commit 只做一件事，禁止混入无关改动。
- `feat`/`fix`/`refactor`/`perf` 必须写 `why:` / `what:` / `impact:` 三行，描述紧跟在冒号后同一行内。
- 常用 scope：`core`、`docs`、`build`、`ci`、`deps`、`e2e`、`plugin-<name>`（如 `plugin-mysql`、`plugin-postgresql`）。

## Release Notes 规范

- 所有发行说明文件（`release-notes/<version>.md`）与 GitHub Release 正文必须采用**中英文双语**，与 Java 6.x 发行规范保持一致：上半部分为完整英文说明，中间以 `---` 分隔，下半部分为完整中文说明（标题格式 `# Addax <version>（中文版）`）。
