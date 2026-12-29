<p align="center">
    <img alt="Addax Logo" src="https://github.com/wgzhao/Addax/blob/master/images/logo.svg?raw=true" width="205" />
</p>
<p align="center"><b>Addax Next — 高密度单机离线批量采集引擎（Go）</b></p>
<p align="center"><b>简体中文</b> | <a href="README_en.md">English</a></p>

> [!IMPORTANT]
> 你当前位于 **`next` 长期演进分支**（Go 下一代核心引擎，最新预览版 [`2026.12-alpha.2`](release-notes/2026.12-alpha.2.md)），与 `master` 分支的 Java 6.x 稳定版并行维护并分别发版。
> 如需查看稳定的 Java 6.x 版本源码与文档，请切换至 [`master`](https://github.com/wgzhao/Addax/tree/master) 分支。

## 定位与核心特性

Addax Next 聚焦 **纯离线批量采集、单机高并发（单机同时运行数十至上百个任务）** 场景，明确不做 CDC/流批一体（交由 Flink SQL / SeaTunnel 等），把全部工程复杂度投入到**极致吞吐、极低内存、开箱即用与故障可恢复性**：

- **极低资源占用**：纯 Go 静态单二进制（`CGO_ENABLED=0`），毫秒级冷启动；单任务峰值 RSS 仅 **20–120 MB**（对比 Java 1.9–11.4 GB），轻松承载单机 100+ 并发任务。
- **29 组纯 Go 原生数据源 + 共享 JDBC Bridge**：内置主流 RDBMS / OLAP / 文件 / 对象存储 / HDFS（纯 Go Parquet、ORC、Snappy/Zstd 与 Kerberos）/ NoSQL / 时序 / MQ 插件；达梦、人大金仓、DB2、OceanBase 等长尾 JDBC 数据源通过预编译 Java 8+ 共享常驻 `addax-jdbc-bridge` 零侵入接入（多任务共享单 JVM，按需自动拉起）。
- **列式批内存模型 + 有界背压**：同构列式批（`ColumnarBatch`）配合固定容量 `BoundedPool` 复用内存槽位，支持令牌桶限速与脏数据容忍策略（默认 Fail-Fast），大幅减少 GC 压力且内存严格有界。
- **动态分片调度（Work Stealing）**：启动时生成确定性 Split Plan（支持整数/日期/字符串与抗倾斜分位采样分片），多协程动态抢占消费，消除主键空洞与数据倾斜导致的长尾。
- **确定性断点续传与幂等**：内置分片级本地 Checkpoint（`--job-id` / `--state-dir` / `--resume`），中断重跑仅执行未完成分片；文件输出采用 Split Staging 原子发布。
- **高度兼容现有配置**：直接兼容 Addax JSON / JSONC（带注释）/ YAML Job 文件、`-p` / `-D` 原生变量替换、`${enc:...}` 加密密码、`conf/core.json` 自动加载、遗留字符串布尔值以及内置轻量 Transformer（`dx_substr`、`dx_replace`、`dx_filter`、`dx_pad`、`dx_trim`、`dx_lower`、`dx_upper`、`dx_md5`）。

## 性能与精度基线

完整实测环境、边界覆盖与复测 SHA-256 记录见 **[PERFORMANCE.md](PERFORMANCE.md)**，多数据源容器 E2E 准确性验证见 **[e2e/ACCURACY_MATRIX.md](e2e/ACCURACY_MATRIX.md)**：

- **纯数据面吞吐**（100 万行 × 14 列，~150 MB 逻辑数据，MySQL 8.0 / PostgreSQL 16）：
  - MySQL 读 → txt：**3.6x–4.1x** 更快（最高 347 万 rows/s）
  - MySQL Copy：**2.2x–3.1x** 更快（最高 53.2 万 rows/s）
  - PostgreSQL 读 → txt：**4.1x–6.3x** 更快（最高 633 万 rows/s）
  - PostgreSQL Copy（原生 `COPY FROM`）：**2.7x–3.0x** 更快（最高 117.6 万 rows/s）
- **峰值 RSS 内存**：Go **20–120 MB** vs Java **1.9–11.4 GB**（降低 **1–2 个数量级**）。
- **精度验证**：MySQL / PostgreSQL 全边界用例（BC / 0001 AD / 1582 / 9999、微秒级 `DATETIME(6)` / `TIMESTAMP(6)` / `TIMESTAMPTZ(6)` / `TIME(6)`、PostgreSQL `TIMETZ`、`DECIMAL(30,10)`、`VARBINARY`/`BYTEA`、UTF-8/Emoji、NULL）在 `TZ=UTC`、`TZ=Asia/Shanghai`、`TZ=America/New_York` 下全部 **0 误差**。

## 数据源支持

完整插件清单与特性说明见 **[support_data_sources.md](support_data_sources.md)**（也可直接运行 `./bin/addax --list-plugins` 查看）：

| 类别 | 已支持数据源 |
| :--- | :--- |
| **RDBMS（纯 Go）** | `mysql`、`postgresql`、`greenplum`、`sqlserver`、`oracle`、`sqlite` |
| **OLAP / 云数仓（纯 Go）** | `clickhouse`、`doris`、`starrocks`、`databend`、`bigquery` |
| **文件 / 对象存储 / 大数据（纯 Go）** | `txtfile`、`jsonfile`、`excel`、`dbf`、`ftp`（FTP/SFTP）、`http`、`s3`、`hdfs`（Parquet/ORC/Kerberos）、`hive`（Reader） |
| **NoSQL / 时序 / MQ / 测试（纯 Go）** | `mongodb`、`redis`、`elasticsearch`、`kafka`、`cassandra`、`influxdb2`、`tdengine`、`iotdb`、`stream` |
| **共享 JDBC Bridge（需 JRE 8+）** | `jdbcbridge`、`rdbms`、`dm`（达梦）、`kingbase`（人大金仓）、`oceanbase`、`db2`、`sybase`、`hana` |

## 安装与运行

### 方式一：下载预编译发行包（推荐）

从 [GitHub Releases](https://github.com/wgzhao/Addax/releases) 下载最新预览版压缩包（含 `bin/addax`、`bin/addax.sh`、预编译 `bridge/jdbc-bridge/addax-jdbc-bridge.jar`、`conf/core.json` 与示例任务）。

### 方式二：源码编译

需要 **Go 1.26+**（见 `go.mod`）：

```bash
# 本机编译
go build -o bin/addax ./cmd/addax

# 交叉编译 Linux x86_64 纯静态二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/addax-linux ./cmd/addax

# Docker 镜像构建
docker build -t addax:next .
```

### 常用命令

```bash
# 运行任务（支持 JSON / JSONC / YAML）
./bin/addax job/job.json

# 传递作业变量（Go 原生替换，不经 shell 二次展开）
./bin/addax -Ddt=20261227 -p "-Denv=prod" job.json

# 静态校验与仅分片演练（不写数据）
./bin/addax --check job.json
./bin/addax --dry-run job.json

# 开启分片级断点续传
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state job.json
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state --resume job.json

# 查看内置插件 / 生成 ${enc:...} 密文 / 查看版本
./bin/addax --list-plugins
./bin/addax --encrypt "my-secret"
./bin/addax --version
```

常用运行参数：`--parallelism N`、`--batch-size N`、`--max-memory MB`、`--speed-byte N`、`--speed-record N`、`--core-config PATH`、`--log-level LEVEL`、`--log-dir DIR`、`--no-log-file`。

## 演进路线与架构文档

- 引擎后续开发路线：[ROADMAP.md](ROADMAP.md)
- 下一代一体化 Go 管理端（`addax-server` + `addax worker`）架构纲领：[docs/adr/0001-addax-server-architecture.md](docs/adr/0001-addax-server-architecture.md)
- 发行说明：[release-notes/](release-notes/)

## 开发与代码风格

- **格式化与静态检查**：提交前必须执行 `gofmt -l cmd internal`、`go vet ./...` 与 `go test ./...`，并保持 `CGO_ENABLED=0` 可静态编译。
- **架构约束**：核心引擎与插件设计约定（列式内存复用、微秒 UTC 时间语义、默认 Fail-Fast）详见 [AGENTS.md](AGENTS.md)。
- **贡献与提交规范**：PR 流程与 Conventional Commits 规则见 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 目录结构

```text
.
├── cmd/addax/              # CLI 主入口与插件注册
├── internal/
│   ├── checkpoint/         # 确定性 Split Plan 与本地原子 Checkpoint
│   ├── columnar/           # 列式批内存布局与有界内存池
│   ├── config/             # Addax 兼容配置解析（JSON/JSONC/YAML/变量/密文/core.json）
│   ├── engine/             # 动态分片调度（Work Stealing）、限速、脏数据容忍与执行流水线
│   ├── fileformat/         # 纯 Go Parquet / ORC / Snappy / Zstd 共享编解码
│   ├── spi/                # Reader / Writer SPI 与插件注册中心
│   ├── transformer/        # 内置轻量 Transformer 流水线
│   └── plugins/            # 29 组纯 Go 内置数据源插件与 jdbcbridge 客户端
├── bridge/jdbc-bridge/     # 零依赖 Java 8+ 共享常驻 JDBC Bridge 守护进程
├── conf/                   # 默认运行时配置（core.json）
├── docs/adr/               # 架构决策记录（ADR）
├── e2e/                    # 容器化端到端准确性与回归测试套件
├── release-notes/          # 中英双语版本发行说明
└── PERFORMANCE.md          # 精度与性能基线评测报告
```

## 开源协议

基于 [Apache License 2.0](LICENSE) 协议开源。
