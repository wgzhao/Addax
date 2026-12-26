# Addax Go Engine (`next`) 端到端准确性回归矩阵

本文档记录 `next` 分支纯 Go 内置插件的端到端（E2E）**准确性**验证基线，供后续迭代与回归测试持续更新。

- **最近更新日期**：2026-12-26
- **基线提交**：`06bc56b2a`
- **测试产物**：`CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o bin/addax-linux ./cmd/addax`
- **测试环境**：Linux x86_64（`ai-server`）+ 真实/容器化数据源，默认覆盖异构数据类型（整数、负浮点、布尔、`NULL`、日期时间、中文 UTF-8 `北京_UTF8`）
- **状态说明**：
  - `PASS`：已完成真实服务/容器端到端读写准确性核对 + 单元测试通过
  - `UNIT_ONLY`：无现成镜像，已通过 `go test` 单测 / Mock / `httptest.Server` 验证，待补齐真实容器 E2E

## 1. 插件端到端准确性矩阵

| 类别 | 插件对 | 验证目标 / 环境 | 状态 | 准确性验证要点 |
| :--- | :--- | :--- | :---: | :--- |
| RDBMS | `mysqlreader` + `mysqlwriter` | `mysql:8.0.46` | **PASS** | 全类型边界矩阵（`DATETIME(6)`/`TIMESTAMP(6)`/`TIME`/`DECIMAL(30,10)`/二进制/UTF-8/NULL），`UTC`/`Asia/Shanghai`/`America/New_York` 跨时区 0 差异（见 [PERFORMANCE.md](../PERFORMANCE.md)） |
| RDBMS | `postgresqlreader` + `postgresqlwriter` | `postgres:16.15` | **PASS** | 二进制 `COPY FROM` + `TIMETZ` 回退写入，BC..9999、微秒精度、跨库 MySQL↔PG 0 差异（见 [PERFORMANCE.md](../PERFORMANCE.md)） |
| RDBMS | `greenplumreader` + `greenplumwriter` | `postgres:16`（PG 协议兼容） | **PASS** | 4 行二进制 `COPY` 写入 + 回读、`preSql` 建表、UTF-8、`NULL` 一致 |
| RDBMS | `sqlitereader` + `sqlitewriter` | Linux x86_64 本地文件 | **PASS** | 4 行写入 + 回读、`preSql` 建表、UTF-8、`NULL` 一致 |
| RDBMS | `sqlserverreader` + `sqlserverwriter` | 待补容器 | **UNIT_ONLY** | JDBC/jTDS 解析、方言 SQL、类型映射单测通过 |
| RDBMS | `oraclereader` + `oraclewriter` | 待补容器 | **UNIT_ONLY** | `go-ora/v2` Easy Connect/SID/TNS 解析、`INSERT ALL`/`MERGE` 单测通过 |
| OLAP / DW | `clickhousereader` + `clickhousewriter` | `clickhouse/clickhouse-server:26.3.1.896` | **PASS** | HTTP（8123）与 Native TCP（9000）双协议 4 行读写、`preSql` 建表、`DESCRIBE` 探测、UTF-8、`NULL` 一致 |
| OLAP / DW | `hivereader` | `apache/hive:4.0.1`（`wgzhao/hive-go`） | **PASS** | 4 行读取、UTF-8、`NULL`、类型完全一致 |
| OLAP / DW | `dorisreader` + `doriswriter` | 待补容器 | **UNIT_ONLY** | MySQL 读 + HTTP Stream Load 写单测（`httptest.Server`）通过 |
| OLAP / DW | `starrocksreader` + `starrockswriter` | 待补容器 | **UNIT_ONLY** | MySQL 读 + HTTP Stream Load 写单测（`httptest.Server`）通过 |
| OLAP / DW | `databendreader` + `databendwriter` | 待补容器 | **UNIT_ONLY** | HTTP SQL API 读写单测（`httptest.Server`）通过 |
| 文件与传输 | `streamreader` + `streamwriter` | Linux x86_64 本地 | **PASS** | 100 万行生成/输出与 Java Addax 核对一致 |
| 文件与传输 | `txtfilereader` + `txtfilewriter` | Linux x86_64 本地 | **PASS** | 4 行读写、自定义分隔符、UTF-8、`NULL`、类型一致 |
| 文件与传输 | `jsonfilereader` + `jsonfilewriter` | Linux x86_64 本地 | **PASS** | 4 行 JSONL 读写、UTF-8、`NULL`、类型一致 |
| 文件与传输 | `excelreader` + `excelwriter` | Linux x86_64 本地 | **PASS** | 4 行 `.xlsx` 读写、UTF-8、`NULL`、类型一致 |
| 文件与传输 | `dbfreader` + `dbfwriter` | Linux x86_64 本地 | **PASS** | 4 行 `.dbf` 读写、UTF-8、`NULL`、数值一致 |
| 文件与传输 | `httpreader` + `httpwriter` | 本地 Python3 HTTP 服务 | **PASS** | 4 行 POST + GET、UTF-8、`NULL` 一致 |
| 文件与传输 | `s3reader` + `s3writer` | `adobe/s3mock:latest` | **PASS** | 4 行 PutObject + GetObject、UTF-8、`NULL` 一致 |
| 文件与传输 | `hdfsreader` + `hdfswriter` | 真实 HA HDFS 集群（`hdfs://yytz`，`hdfs-site.xml`） | **PASS** | `/tmp` 目录 `\u0001` 分隔写入与回读（0.269s 写 / 0.041s 读），4 行整数、负浮点、布尔、`NULL`、日期、UTF-8 完全一致 |
| 文件与传输 | `ftpreader` + `ftpwriter` | 待补容器 | **UNIT_ONLY** | FTP / SFTP 配置解析与协议单测通过 |
| NoSQL / MQ / 云数仓 | `redisreader` + `rediswriter` | `redis:7-alpine` | **PASS** | 3 组 KV `SET` + `SCAN`、UTF-8 一致 |
| NoSQL / MQ / 云数仓 | `mongodbreader` + `mongodbwriter` | `mongo:6.0` | **PASS** | 4 文档 `InsertMany` + `Find`、UTF-8、`NULL` 一致 |
| NoSQL / MQ / 云数仓 | `elasticsearchreader` + `elasticsearchwriter` | `elasticsearch/elasticsearch:8.11.0` | **PASS** | 4 文档 Bulk 写入 + Scroll 读取、UTF-8、`NULL` 一致 |
| NoSQL / MQ / 云数仓 | `bigqueryreader` + `bigquerywriter` | `ghcr.io/goccy/bigquery-emulator:0.8.1` | **PASS** | 4 行 Load + Query、UTF-8、`NULL` 一致 |
| NoSQL / MQ / 云数仓 | `kafkareader` + `kafkawriter` | 待补容器 | **UNIT_ONLY** | `franz-go` 配置与消息编解码单测通过 |
| NoSQL / MQ / 云数仓 | `cassandrareader` + `cassandrawriter` | 待补容器 | **UNIT_ONLY** | CQL 查询构建与类型转换单测通过 |
| NoSQL / MQ / 云数仓 | `influxdb2reader` + `influxdb2writer` | 待补容器 | **UNIT_ONLY** | Line Protocol 与 Flux 查询单测（`httptest.Server`）通过 |
| NoSQL / MQ / 云数仓 | `tdenginereader` + `tdenginewriter` | 待补容器 | **UNIT_ONLY** | 纯 Go REST `/rest/sql` 单测（`httptest.Server`）通过 |
| NoSQL / MQ / 云数仓 | `iotdbreader` + `iotdbwriter` | 待补容器 | **UNIT_ONLY** | 纯 Go REST v2 单测（`httptest.Server`）通过 |

## 2. 本轮实测暴露并已修复的问题

1. **`804ebfdf9`（`internal/plugins/rdbms/writer.go`）**：`Prepare` 原先在 `preSql` 之前调用 `resolveColumns`，导致在 `preSql` 中 `CREATE TABLE` 的作业报错。已调整顺序并在 SQLite / Greenplum / ClickHouse 上复测通过。
2. **`9bdc80125`（`internal/plugins/clickhouse/`）**：ClickHouse HTTP `FORMAT Native` 对 `WHERE 1=0` 返回空响应导致 `ColumnTypes()` 为空。已改为 `DESCRIBE TABLE` / `DESCRIBE (query)`，HTTP（8123）与 Native TCP（9000）均复测通过。
3. **`06bc56b2a`（`internal/plugins/hdfs/fs.go`）**：生产 HA HDFS 配置使用逻辑 `defaultFS`（如 `hdfs://yytz`）+ `hdfsSitePath`。已补齐 `hdfsSitePath` XML 与 `hadoopConfig` 解析并在真实 HA 集群上复测通过。

## 3. 回归验证步骤

```bash
# 1. 本地静态检查与单元测试
gofmt -l cmd internal
go vet ./...
go test ./...

# 2. 静态交叉编译 Linux x86_64 二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o bin/addax-linux ./cmd/addax

# 3. 同步至远端测试机执行容器/集群 E2E 回归
rsync -az bin/addax-linux ai-server:/var/tmp/addax-linux
```
