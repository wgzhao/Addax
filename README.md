<p align="center">
    <img alt="Addax Logo" src="https://github.com/wgzhao/Addax/blob/master/images/logo.svg?raw=true" width="205" />
</p>
<p align="center"><b>Addax Next — 高密度单机离线批量采集引擎（Go）</b></p>
<p align="center"><b>简体中文</b> | <a href="README_en.md">English</a></p>

> [!IMPORTANT]
> 你当前位于 **`next` 长期演进分支**（Go 下一代核心引擎），与 `master` 分支的 Java 6.x 稳定版并行维护并分别发版。
> 如需查看稳定的 Java 6.x 版本源码与文档，请切换至 [`master`](https://github.com/wgzhao/Addax/tree/master) 分支。

## 定位与核心特性

Addax Next 聚焦 **纯离线批量采集、纯单机高并发（单机同时运行数十至上百个任务）** 场景，明确不做 CDC/流批一体（交由 Flink SQL / SeaTunnel 等）与 Schema 演进（交由 [Addax Admin](https://github.com/wgzhao/addax-admin)），把全部工程复杂度投入到**极致吞吐、极低内存与故障可恢复性**：

- **极低资源占用**：纯 Go 静态单二进制（`CGO_ENABLED=0`，约 14 MB），毫秒级冷启动；单任务峰值 RSS 仅 **20–120 MB**（对比 Java 1.9–11.4 GB），轻松承载单机 100+ 并发任务。
- **列式批内存模型 + 有界背压**：Arrow 同构列式批（`ColumnarBatch`）配合固定容量 `BoundedPool` 复用内存槽位，大幅减少 GC 压力且内存严格有界。
- **动态分片调度（Work Stealing）**：启动时生成确定性 Split Plan，多协程从共享队列动态抢占消费，消除主键空洞与数据倾斜导致的长尾。
- **确定性断点续传与幂等**：内置分片级本地 Checkpoint（`--job-id` / `--state-dir` / `--resume`），中断重跑仅执行未完成分片；文件输出采用 Split Staging 原子发布。
- **配置兼容**：直接复用现有 Addax JSON Job 配置格式（兼容 `content` 对象/数组、`connection` 对象/数组、`@table` 占位符、`splitPk`、`writeMode`、`preSql`/`postSql`）。

## 性能与精度基线

完整实测环境、边界覆盖与复测 SHA-256 记录见 **[PERFORMANCE.md](PERFORMANCE.md)**：

- **纯数据面吞吐**（100 万行 × 14 列，~150 MB 逻辑数据，MySQL 8.0 / PostgreSQL 16）：
  - MySQL 读 → txt：**3.6x–4.1x** 更快（最高 347 万 rows/s）
  - MySQL Copy：**2.2x–3.1x** 更快（最高 53.2 万 rows/s）
  - PostgreSQL 读 → txt：**4.1x–6.3x** 更快（最高 633 万 rows/s）
  - PostgreSQL Copy（原生 `COPY FROM`）：**2.7x–3.0x** 更快（最高 117.6 万 rows/s）
- **峰值 RSS 内存**：Go **20–120 MB** vs Java **1.9–11.4 GB**（降低 **1–2 个数量级**）。
- **精度验证**：MySQL / PostgreSQL 同库与跨库全边界用例（BC / 0001 AD / 1582 / 9999、微秒级 `DATETIME(6)` / `TIMESTAMP(6)` / `TIMESTAMPTZ(6)` / `TIME(6)`、PostgreSQL `TIMETZ`、MySQL 极端 `TIME`、`DECIMAL(30,10)`、`VARBINARY`/`BYTEA`、UTF-8/Emoji、NULL）在 `TZ=UTC`、`TZ=Asia/Shanghai`、`TZ=America/New_York` 下全部 **0 误差**。

## 数据源支持

完整支持状态与路线规划（原生内置 vs 共享 JDBC Bridge）见 **[support_data_sources.md](support_data_sources.md)**。当前已内置：

| 数据源 | Reader | Writer | 关键特性 |
| :--- | :---: | :---: | :--- |
| `stream` | ✅ | ✅ | 常量 / `random` / `incr` 生成，控制台 / Staging 文件 / 丢弃模式 |
| `txtfile` | — | ✅ | `txt`/`csv`、`truncate`/`overwrite`/`append`/`nonConflict`、`gzip`、Split Staging 原子发布 |
| `mysql` | ✅ | ✅ | 兼容 `jdbc:mysql://`、`splitPk` 动态切分、`insert`/`replace`/`update`、驱动与会话时区绑定 |
| `postgresql` | ✅ | ✅ | 兼容 `jdbc:postgresql://`、`splitPk` 动态切分、原生二进制 `COPY FROM`（`TIMETZ` 等未知 OID 自动回退参数化 `INSERT`）、`update(keys...)` |

## 构建与运行

### 环境要求

- Go **1.25+**

### 编译

```bash
# 本机编译
go build -o bin/addax ./cmd/addax

# 交叉编译 Linux x86_64 纯静态二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/addax-linux ./cmd/addax

# Docker 镜像构建
docker build -t addax:next .
```

### 运行

```bash
# 运行任务（兼容现有 Addax JSON 配置）
./bin/addax job.json

# 开启分片级断点续传
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state job.json
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state --resume job.json
```

常用 CLI 参数：

- `--channel N`：覆盖 `job.setting.speed.channel`
- `--batch-size N`：单批列式行数（默认 `4096`）
- `--max-memory MB`：有界批内存池上限（默认 `64`）
- `--job-id ID` / `--state-dir DIR` / `--resume`：分片级 Checkpoint 持久化与断点续传

## 开发与代码风格

- **格式化与静态检查**：提交前必须执行 `gofmt -w .`、`go vet ./...` 与 `go test ./...`，并保持 `CGO_ENABLED=0` 可静态编译。
- **架构约束**：核心引擎与插件设计约定（列式内存复用、微秒 UTC 时间语义、默认 Fail-Fast）详见 [AGENTS.md](AGENTS.md)。
- **贡献与提交规范**：PR 流程与 Conventional Commits 规则见 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 目录结构

```text
.
├── cmd/addax/           # CLI 主入口
├── internal/
│   ├── checkpoint/      # 确定性 Split Plan 与本地原子 Checkpoint
│   ├── columnar/        # 列式批内存布局与有界内存池
│   ├── config/          # Addax 兼容 Job 配置解析
│   ├── engine/          # 动态分片调度（Work Stealing）与执行流水线
│   ├── plugin/          # Reader / Writer SPI 与插件注册中心
│   └── plugins/         # 内置数据源插件（stream / txtfile / rdbms / mysql / postgresql）
├── e2e/                 # 容器化端到端回归测试套件
└── PERFORMANCE.md       # MySQL / PostgreSQL 精度与性能基线评测报告
```

## 开源协议

基于 [Apache License 2.0](LICENSE) 协议开源。
