# Addax Go Engine (`next`) 端到端准确性回归矩阵

本文档记录 `next` 分支纯 Go 内置插件的端到端（E2E）**准确性**验证基线，供后续迭代与回归测试持续更新。

- **最近更新日期**：2026-12-26
- **基线提交**：`124554d62` + 本轮插件修复
- **测试产物**：`CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o bin/addax-linux ./cmd/addax`
- **测试环境**：Linux x86_64 + 真实/容器化数据源，默认覆盖异构数据类型（整数、负浮点、布尔、`NULL`、日期时间、中文 UTF-8 `北京_UTF8`）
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
| RDBMS | `sqlserverreader` + `sqlserverwriter` | 外部 SQL Server 2019 实例 | **PASS** | 4 行异构数据读写 + `MERGE update(id)`，与 JDBC 直连结果逐列一致 |
| RDBMS | `oraclereader` + `oraclewriter` | 外部 Oracle 21c XE 实例 | **PASS** | 4 行异构数据读写、`INSERT ALL` + `MERGE update(id)`，与 JDBC 直连结果逐列一致（修复 MERGE 别名与 update key 大小写） |
| OLAP / DW | `clickhousereader` + `clickhousewriter` | `clickhouse/clickhouse-server:26.3.1.896` | **PASS** | HTTP（8123）与 Native TCP（9000）双协议 4 行读写、`preSql` 建表、`DESCRIBE` 探测、UTF-8、`NULL` 一致 |
| OLAP / DW | `hivereader` | `apache/hive:4.0.1`（`wgzhao/hive-go`） | **PASS** | 4 行读取、UTF-8、`NULL`、类型完全一致 |
| OLAP / DW | `dorisreader` + `doriswriter` | Doris 4.0.4 | **PASS** | MySQL 协议 4 行读取 + HTTP Stream Load 写入、`preSql` TRUNCATE、UTF-8、`NULL`、微秒时间一致 |
| OLAP / DW | `starrocksreader` + `starrockswriter` | `starrocks/allin1-ubuntu`（StarRocks 4.0.0） | **PASS** | MySQL 协议 4 行读取 + HTTP Stream Load 写入、`preSql` TRUNCATE、UTF-8、`NULL` 一致 |
| OLAP / DW | `databendreader` + `databendwriter` | 暂无现成镜像（本轮暂缓） | **UNIT_ONLY** | HTTP SQL API 读写单测（`httptest.Server`）通过 |
| 文件与传输 | `streamreader` + `streamwriter` | Linux x86_64 本地 | **PASS** | 100 万行生成/输出与 Java Addax 核对一致 |
| 文件与传输 | `txtfilereader` + `txtfilewriter` | Linux x86_64 本地 | **PASS** | 4 行读写、自定义分隔符、UTF-8、`NULL`、类型一致 |
| 文件与传输 | `jsonfilereader` + `jsonfilewriter` | Linux x86_64 本地 | **PASS** | 4 行 JSONL 读写、UTF-8、`NULL`、类型一致 |
| 文件与传输 | `excelreader` + `excelwriter` | Linux x86_64 本地 | **PASS** | 4 行 `.xlsx` 读写、UTF-8、`NULL`、类型一致 |
| 文件与传输 | `dbfreader` + `dbfwriter` | Linux x86_64 本地 | **PASS** | 4 行 `.dbf` 读写、UTF-8、`NULL`、数值一致 |
| 文件与传输 | `httpreader` + `httpwriter` | 本地 Python3 HTTP 服务 | **PASS** | 4 行 POST + GET、UTF-8、`NULL` 一致 |
| 文件与传输 | `s3reader` + `s3writer` | `adobe/s3mock:latest` | **PASS** | 4 行 PutObject + GetObject、UTF-8、`NULL` 一致 |
| 文件与传输 | `hdfsreader` + `hdfswriter` | 真实 HA HDFS 集群（`hdfs://yytz`，`hdfs-site.xml`） | **PASS** | `/tmp` 目录 `\u0001` 分隔写入与回读（0.269s 写 / 0.041s 读），4 行整数、负浮点、布尔、`NULL`、日期、UTF-8 完全一致 |
| 文件与传输 | `ftpreader` + `ftpwriter` | 本地 FTP 服务 + SFTP 服务（sshd） | **PASS** | FTP / SFTP 双协议 4 行读写、UTF-8、`NULL`、微秒时间一致 |
| NoSQL / MQ / 云数仓 | `redisreader` + `rediswriter` | `redis:7-alpine` | **PASS** | 3 组 KV `SET` + `SCAN`、UTF-8 一致 |
| NoSQL / MQ / 云数仓 | `mongodbreader` + `mongodbwriter` | `mongo:6.0` | **PASS** | 4 文档 `InsertMany` + `Find`、UTF-8、`NULL` 一致 |
| NoSQL / MQ / 云数仓 | `elasticsearchreader` + `elasticsearchwriter` | `elasticsearch/elasticsearch:8.11.0` | **PASS** | 4 文档 Bulk 写入 + Scroll 读取、UTF-8、`NULL` 一致 |
| NoSQL / MQ / 云数仓 | `bigqueryreader` + `bigquerywriter` | `ghcr.io/goccy/bigquery-emulator:0.8.1` | **PASS** | 4 行 Load + Query、UTF-8、`NULL` 一致 |
| NoSQL / MQ / 云数仓 | `kafkareader` + `kafkawriter` | `apache/kafka:3.9.0` | **PASS** | 4 条 JSON 消息读取 + 写入、UTF-8、`NULL`、时间一致（修复 timestamp 微秒精度丢失） |
| NoSQL / MQ / 云数仓 | `cassandrareader` + `cassandrawriter` | `cassandra:4.1`（4.1.12） | **PASS** | CQL 4 行读写、UTF-8、`NULL`、毫秒时间一致（修复 NULL 被读成零值） |
| NoSQL / MQ / 云数仓 | `influxdb2reader` + `influxdb2writer` | `influxdb:2.8` | **PASS** | Line Protocol 写 + Flux 读、tag/field、UTF-8、`NULL`、微秒时间一致；空字符串字段受客户端 CSV 解析限制读回为 `NULL` |
| NoSQL / MQ / 云数仓 | `tdenginereader` + `tdenginewriter` | `tdengine/tdengine:3.3.6.0` | **PASS** | REST `/rest/sql` 4 行读写、UTF-8、`NULL`、引号/反斜杠转义一致（修复字符串反斜杠转义） |
| NoSQL / MQ / 云数仓 | `iotdbreader` + `iotdbwriter` | `apache/iotdb:2.0.12-standalone` | **PASS** | REST v2 tree 模型（`insertTablet` + 时间切分）与 table 模型 4 行读写、UTF-8、`NULL`、毫秒时间一致（修复 `is_aligned` 与 table 响应 `values` 字段） |

## 2. 本轮实测暴露并已修复的问题

1. **`804ebfdf9`（`internal/plugins/rdbms/writer.go`）**：`Prepare` 原先在 `preSql` 之前调用 `resolveColumns`，导致在 `preSql` 中 `CREATE TABLE` 的作业报错。已调整顺序并在 SQLite / Greenplum / ClickHouse 上复测通过。
2. **`9bdc80125`（`internal/plugins/clickhouse/`）**：ClickHouse HTTP `FORMAT Native` 对 `WHERE 1=0` 返回空响应导致 `ColumnTypes()` 为空。已改为 `DESCRIBE TABLE` / `DESCRIBE (query)`，HTTP（8123）与 Native TCP（9000）均复测通过。
3. **`06bc56b2a`（`internal/plugins/hdfs/fs.go`）**：生产 HA HDFS 配置使用逻辑 `defaultFS`（如 `hdfs://yytz`）+ `hdfsSitePath`。已补齐 `hdfsSitePath` XML 与 `hadoopConfig` 解析并在真实 HA 集群上复测通过。
4. **`internal/plugins/oracle/oracle.go`**：MERGE 使用 `_t` / `_s` 作为表别名，Oracle 不接受下划线开头的未引用标识符（`ORA-00911`）；改为 `tgt` / `src`。同时将 `update(...)` 的 key 按配置列名大小写解析，避免 `update(id)` 生成不存在的小写引用标识符 `"id"`（`ORA-00904`）。已更新 `oracle_test.go`。
5. **`internal/plugins/kafka/kafka.go`**：`kafkawriter` 序列化 timestamp 时固定格式到秒，丢失微秒精度；改为非零微秒时输出 `2006-01-02 15:04:05.999999`。
6. **`internal/plugins/cassandra/cassandra.go`**：`cassandrareader` 直接扫描 `RowData.Values` 的 `*T` 目标，gocql 会把 NULL 写成 Go 零值（`false` / `0` / `""`）；改为通过 `**T` 可空目标扫描，使 NULL 正确输出为空值。
7. **`internal/plugins/tdengine/tdengine.go`**：`tdenginewriter` 字符串字面量只转义单引号，反斜杠被 TDengine SQL 解析器吞掉；改为先转义 `\` 再转义 `'`。
8. **`internal/plugins/iotdb/iotdb.go`**：`iotdbwriter` 的 REST `/rest/v2/insertTablet` 请求缺少 `is_aligned` 字段，IoTDB 2.0.12 返回 `code=305`；补充 `"is_aligned": false`。`iotdbreader` 的 table 模型误用旧版 `dataset` 字段，2.x 实际返回 `values`，已兼容两者。
9. **验证环境备注**：SQL Server / Oracle 使用外部共享实例，测试使用独立临时表 `ADDAX_NEXT_ACC_SRC` / `ADDAX_NEXT_ACC_DST`；IoTDB 2.0.12 standalone 需在 `iotdb-system.properties` 中启用 `enable_rest_service=true`（默认关闭），TDengine 默认保留期会拒绝 2000 年以前的测试时间戳。

## 3. 回归验证步骤

```bash
# 1. 本地静态检查与单元测试
gofmt -l cmd internal
go vet ./...
go test ./...

# 2. 静态交叉编译 Linux x86_64 二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o bin/addax-linux ./cmd/addax

# 3. 同步至测试机执行容器/集群 E2E 回归
rsync -az bin/addax-linux <test-host>:/var/tmp/addax-linux
```
