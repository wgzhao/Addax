# Addax Next (`next`) 数据源支持清单与规划

`next` 分支采用 **“高频数据源纯 Go 原生内置 + 长尾/强 JVM 生态数据源外部进程化（共享常驻 JDBC Bridge / Lakehouse Bridge）”** 架构，保持主二进制 `CGO_ENABLED=0` 纯静态编译。

## 1. 已内置（纯 Go 原生）

| 数据源 | Reader | Writer | 说明 |
| :--- | :---: | :---: | :--- |
| `stream` | ✅ | ✅ | 测试数据生成与控制台/文件/空丢弃输出 |
| `txtfile` | 🚧 | ✅ | 支持 `txt`/`csv`、`gzip`、Split Staging 原子发布 |
| `mysql` | ✅ | ✅ | 兼容 MySQL 5.6–9.x、`jdbc:mysql://`、`splitPk`、多行批量 `INSERT`/`REPLACE`/`UPSERT` |
| `postgresql` | ✅ | ✅ | 兼容 `jdbc:postgresql://`、`splitPk`、原生二进制 `COPY FROM`、`ON CONFLICT`、`TIMETZ` |

## 2. 规划内置（纯 Go 原生，零 CGO）

- **RDBMS / OLAP**：`greenplum`、`sqlserver`、`clickhouse`、`doris`、`starrocks`、`databend`、`sqlite`、`oracle`（纯 Go 轻量模式）
- **文件与对象存储**：`txtfilereader`、`jsonfile`、`excel`、`dbf`、`s3`、`ftp`、`http`、`hdfs`（标准协议）
- **NoSQL / 时序 / MQ / 云数仓**：`mongodb`、`redis`、`elasticsearch`、`kafka`、`cassandra`、`influxdb2`、`tdengine`、`iotdb`、`bigquery`

## 3. 规划通过外部 Bridge 接入（不污染主二进制）

- **共享常驻 JDBC Bridge（Java，Unix Socket + Arrow IPC）**：
  - `rdbms`（通用 JDBC：达梦、人大金仓、OceanBase、GBase、DB2、Informix、GaussDB 等）
  - `oracle`（企业级老版本/高级特性兜底）、`hana`、`sybase`、`access`、`hbase20xsql`
- **JVM Lakehouse / Hadoop Bridge**：
  - `hive`、`iceberg`、`paimon`、`deltalake`、`hbase20x`、`kudu`
- **独立 CGO 外部插件**：
  - `duckdb`
