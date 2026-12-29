# Addax Next (`next`) 数据源支持清单与规划

`next` 分支采用 **“高频数据源纯 Go 原生内置 + 长尾/厂商专有 JDBC 数据源共享常驻 JDBC Bridge”** 架构，保持主二进制 `CGO_ENABLED=0` 纯静态编译。可通过 `./bin/addax --list-plugins` 查看当前二进制内置的全部插件。

---

## 1. 已内置（纯 Go 原生，零 CGO — 29 组）

### 关系型数据库（RDBMS）

| 数据源 | Reader | Writer | 说明 |
| :--- | :---: | :---: | :--- |
| `mysql` | ✅ | ✅ | 兼容 MySQL 5.6–9.x、`jdbc:mysql://`、`splitPk`（整数/日期/字符串/抗倾斜采样）、`insert`/`replace`/`update` |
| `postgresql` | ✅ | ✅ | 兼容 `jdbc:postgresql://`、`splitPk`、原生二进制 `COPY FROM`、`ON CONFLICT`、`TIMETZ` |
| `greenplum` | ✅ | ✅ | 兼容 Greenplum 协议与分布式读写 |
| `sqlserver` | ✅ | ✅ | 兼容 SQL Server JDBC URL 与批量写入 |
| `oracle` | ✅ | ✅ | 纯 Go 协议（`go-ora`），免 Oracle Instant Client / CGO |
| `sqlite` | ✅ | ✅ | 纯 Go SQLite（`modernc.org/sqlite`），免 CGO |

### OLAP 与云数仓

| 数据源 | Reader | Writer | 说明 |
| :--- | :---: | :---: | :--- |
| `clickhouse` | ✅ | ✅ | 原生 ClickHouse Go 驱动批量读写 |
| `doris` | ✅ | ✅ | 查询读取与 Stream Load 批量写入 |
| `starrocks` | ✅ | ✅ | 查询读取与 Stream Load 批量写入 |
| `databend` | ✅ | ✅ | 原生 HTTP 批量读写 |
| `bigquery` | ✅ | ✅ | Google BigQuery 读写 |

### 文件、对象存储与大数据

| 数据源 | Reader | Writer | 说明 |
| :--- | :---: | :---: | :--- |
| `txtfile` | ✅ | ✅ | `txt`/`csv`、`gzip`/`snappy`/`zstd`、Split Staging 原子发布 |
| `jsonfile` | ✅ | ✅ | JSON / JSON Lines 读写与压缩 |
| `excel` | ✅ | ✅ | `.xlsx` 读写（流式 XML/ZIP；暂不支持 `.xls` 与加密文件） |
| `dbf` | ✅ | ✅ | DBF 文件读写 |
| `ftp` | ✅ | ✅ | 支持 FTP 与 SFTP 协议 |
| `http` | ✅ | ✅ | HTTP / REST 数据源读写 |
| `s3` | ✅ | ✅ | S3 及兼容对象存储（MinIO / OSS 等），支持压缩与多格式 |
| `hdfs` | ✅ | ✅ | 纯 Go 读写，支持 Text / Parquet / ORC、Gzip / Snappy / Zstd 及 Kerberos 认证 |
| `hive` | ✅ | — | 纯 Go HiveServer2 读取（写入通过 `hdfswriter`；需 Kerberos 时可走 `jdbcbridge`） |

### NoSQL、时序、消息队列与测试

| 数据源 | Reader | Writer | 说明 |
| :--- | :---: | :---: | :--- |
| `mongodb` | ✅ | ✅ | 兼容 MongoDB 4.0+ / 4.2+ / 4.4+ |
| `redis` | ✅ | ✅ | String / Hash / List / Set 等常用结构读写 |
| `elasticsearch` | ✅ | ✅ | 游标分页读取与 Bulk API 写入 |
| `kafka` | ✅ | ✅ | 基于 `franz-go` 纯 Go 消费与生产 |
| `cassandra` | ✅ | ✅ | CQL 批量读写 |
| `influxdb2` | ✅ | ✅ | Flux 查询与 Line Protocol 批量写入 |
| `tdengine` | ✅ | ✅ | REST 接口批量读写 |
| `iotdb` | ✅ | ✅ | 时序数据批量读写 |
| `stream` | ✅ | ✅ | 常量 / `random` / `incr` 测试数据生成，控制台 / 文件 / 丢弃输出 |

---

## 2. 已内置（共享常驻 JDBC Bridge，免污染主二进制 — 8 组透明路由）

针对强依赖厂商专有 JDBC 驱动的长尾数据源，发行包已内置零依赖预编译的 Java 8+ `bridge/jdbc-bridge/addax-jdbc-bridge.jar`（多任务共享单 JVM、支持 Unix Domain Socket 与按需自动拉起，详见 [bridge/jdbc-bridge/USAGE.md](bridge/jdbc-bridge/USAGE.md)）：

| 数据源插件名 | Reader | Writer | 适用场景 |
| :--- | :---: | :---: | :--- |
| `jdbcbridge` / `rdbms` | ✅ | ✅ | 通用 JDBC 兜底（放入任意厂商 JDBC Driver JAR 即可） |
| `dm` | ✅ | ✅ | 达梦数据库 |
| `kingbase` | ✅ | ✅ | 人大金仓 |
| `oceanbase` | ✅ | ✅ | OceanBase（JDBC 专有特性） |
| `db2` | ✅ | ✅ | IBM DB2 |
| `sybase` | ✅ | ✅ | Sybase / SAP ASE |
| `hana` | ✅ | ✅ | SAP HANA |

---

## 3. 后续规划（外部 Bridge / 扩展插件）

- **JVM Lakehouse / Hadoop Bridge**：`iceberg`、`paimon`、`deltalake`、`hbase20x`、`kudu`
- **独立 CGO 外部插件**：`duckdb`
