# Addax Next (Go Engine)

Addax `next` 分支是面向 **纯离线批量采集、单机高并发（单机同时运行数十至上百个任务）** 场景打造的下一代 Go 核心引擎，与 `master` 分支的 Java 版本长期共存并分别发版。

## 核心设计特点

- **极低单任务资源占用**：纯 Go 静态单二进制（`CGO_ENABLED=0`，约 14 MB），毫秒级启动；单任务峰值 RSS 仅 **20–120 MB**（对比 Java 1.9–11.4 GB），专为单机高密度并发设计。
- **列式批内存模型 + 有界背压**：Arrow 同构列式批（`ColumnarBatch`）配合固定容量 `BoundedPool` 复用内存槽位，近零 GC 抖动且内存严格有界。
- **动态分片调度（Work Stealing）**：启动时生成确定性 Split Plan，多协程从共享队列动态抢占执行，消除主键空洞与数据倾斜带来的长尾。
- **分片级断点续传与幂等**：支持 `--job-id` / `--state-dir` / `--resume` 本地持久化分片状态，故障恢复仅重跑未完成分片；文件写入采用 Split Staging 原子发布。
- **配置兼容**：直接复用现有 Addax JSON Job 配置（兼容 `content` 对象/数组、`connection` 对象/数组、`@table` 占位符、`splitPk`、`writeMode`、`preSql`/`postSql`）。

## 性能与精度基线

完整评测环境、边界用例与复测记录见 **[REPORT.md](REPORT.md)**：

- **数据面性能**（100 万行 × 14 列，~150 MB 逻辑数据，MySQL 8.0 / PostgreSQL 16）：
  - MySQL 读 -> txt：**3.6x–4.1x** 更快（最高 347 万 rows/s）
  - MySQL Copy：**2.2x–3.1x** 更快（最高 53.2 万 rows/s）
  - PostgreSQL 读 -> txt：**4.1x–6.3x** 更快（最高 633 万 rows/s）
  - PostgreSQL Copy（原生 `COPY FROM`）：**2.7x–3.0x** 更快（最高 117.6 万 rows/s）
- **内存占用**：Go 峰值 RSS **20–120 MB** vs Java **1.9–11.4 GB**（低 1–2 个数量级）。
- **正确性验证**：MySQL / PostgreSQL 同库与跨库全边界用例（BC/0001/1582/9999 年、微秒级 `DATETIME(6)`/`TIMESTAMP(6)`/`TIMESTAMPTZ(6)`/`TIME(6)`、PostgreSQL `TIMETZ`、MySQL 极端 `TIME`、`DECIMAL(30,10)`、`VARBINARY`/`BYTEA`、UTF-8/Emoji、NULL）在 `TZ=UTC`、`TZ=Asia/Shanghai`、`TZ=America/New_York` 下全部 **0 误差**。

## 当前内置插件

| 数据源 | Reader | Writer | 关键特性 |
| :--- | :---: | :---: | :--- |
| `stream` | ✅ | ✅ | 常量 / `random` / `incr` 生成，控制台 / Staging 文件 / 丢弃模式 |
| `txtfile` | — | ✅ | `txt`/`csv`、`truncate`/`overwrite`/`append`/`nonConflict`、`gzip`、Split Staging 原子发布 |
| `mysql` | ✅ | ✅ | 兼容 `jdbc:mysql://`、`splitPk` 动态切分、`insert`/`replace`/`update`、UTC 时区绑定 |
| `postgresql` | ✅ | ✅ | 兼容 `jdbc:postgresql://`、`splitPk` 动态切分、原生二进制 `COPY FROM`（`TIMETZ` 等无 binary codec 类型自动回退参数化 `INSERT`）、`update(keys...)` |

## 编译

```bash
cd go-engine

# 本机编译
go build -o bin/addax-go ./cmd/addax-go

# 交叉编译 Linux x86_64 纯静态二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/addax-go-linux ./cmd/addax-go
```

## 运行与压测

```bash
# 运行标准 Addax JSON 任务
./bin/addax-go ../core/src/main/job/job.json
./bin/addax-go bench/mysql2pg_sample.json

# 开启分片级断点续传
./bin/addax-go --job-id sync-001 --state-dir /tmp/addax-state bench/stream2txt_1m_dynamic.json
./bin/addax-go --job-id sync-001 --state-dir /tmp/addax-state --resume bench/stream2txt_1m_dynamic.json

# 常用参数
# --channel N      覆盖 job.setting.speed.channel
# --batch-size N   列式批行数（默认 4096）
# --max-memory MB  批内存池上限（默认 64 MB）
```

## 后续演进方向

1. 兼容 `-p` 变量传递、`${var}` 占位符与 YAML Job 配置。
2. 扩展高频纯 Go 原生插件（ClickHouse、Doris/StarRocks、SQL Server、S3、Parquet/ORC 等）。
3. 引入本机共享常驻 `addax-jdbc-bridge`（Unix Socket + Arrow IPC）承接 Oracle / 国产库等长尾 JDBC 数据源。
