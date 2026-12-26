# Addax Go Engine (`next`) 端到端准确性回归矩阵

本文档记录 `next` 分支纯 Go 内置插件的端到端（E2E）**准确性**验证基线，供后续迭代与回归测试持续更新。

- **最近更新日期**：2026-12-26
- **基线提交**：`1cfd45d66` + 本轮 HDFS/ORC/Parquet 修复
- **测试产物**：`CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o bin/addax-linux ./cmd/addax`
- **测试环境**：Linux x86_64 + 真实/容器化数据源，默认覆盖异构数据类型（整数、负浮点、布尔、`NULL`、日期时间、中文 UTF-8 `北京_UTF8`）
- **状态说明**：
  - `PASS`：已完成真实服务/容器端到端读写准确性核对 + 单元测试通过
  - `UNIT_ONLY`：无现成镜像，已通过 `go test` 单测 / Mock / `httptest.Server` 验证，待补齐真实容器 E2E
  - `UNSUPPORTED_ENV`：写入与 Go 侧读取已验证，但当前 Hive 3.1 环境缺少对应解压实现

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
| 文件与传输 | `hdfsreader` + `hdfswriter` | 真实 HA HDFS 集群（`hdfs://yytz`，`hdfs-site.xml`）+ Hive 3.1 | **PASS** | `\u0001` 分隔写入与回读；ORC/Parquet × 多压缩算法写入并由 Hive 逐字段核对，含 `tinyint`/`boolean`/`float`/`double`/`decimal` 边界与谓词下推（详见第 2 节） |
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

## 2. HDFS / ORC / Parquet + Hive 3.1 准确性专项

- **环境**：真实 HA HDFS 集群（`defaultFS=hdfs://yytz` + `hdfsSitePath`）；MariaDB 11.8.6 源表 `test.addax_hdfs_edge`（8 行）；Hive 3.1.0.3.1.4.0-315（HiveServer2，使用 `hive-go` CLI 查询）。
- **类型与边界数据**：`id BIGINT`、`c_tinyint TINYINT`、`c_smallint SMALLINT`、`c_int INT`、`c_bigint BIGINT`、`c_bool BIT(1)`、`c_float FLOAT`、`c_double DOUBLE`、`c_dec_10_2 DECIMAL(10,2)`、`c_dec_38_10 DECIMAL(38,10)`、`c_dec_5_0 DECIMAL(5,0)`、`c_str VARCHAR(255)`、`c_date DATE`、`c_datetime DATETIME(6)`、`c_ts TIMESTAMP(6)`。
  - 覆盖 `tinyint -128/127`、`smallint/int/bigint` 最小/最大值、`boolean` true/false、`float/double` 最大值、最小正规数、最小 subnormal、`NaN`、`±Inf`、`-0.0`、`decimal` 38 位满精度正负边界、UTF-8/空字符串、`1000-01-01`/`9999-12-31` 日期、微秒级日期时间上下界，以及全 `NULL` 行。
  - Hive 表使用与源列一致的自然 schema（`TINYINT`/`FLOAT`/`BOOLEAN`/`DECIMAL(p,s)` 等），逐字段与 MySQL 源表比对。

| 文件格式 | 压缩参数（含大小写） | 写入 | Hive 3.1 读取与值校验 | 说明 |
| :--- | :--- | :---: | :---: | :--- |
| ORC | `zlib` / `gzip` | **PASS** | **PASS** | `zlib` 作为 `gzip`/ORC ZLIB 别名支持 |
| ORC | `snappy` | **PASS** | **PASS** | |
| ORC | `lz4` | **PASS** | **PASS** | |
| ORC | `none` / `uncompressed` | **PASS** | **PASS** | |
| ORC | `zstd` | **PASS** | **UNSUPPORTED_ENV** | Hive 3.1 `orc-core` 无 `CompressionKind.ZSTD`；文件可被 Go ORC reader 读取 |
| PARQUET | `zlib` / `gzip` | **PASS** | **PASS** | `zlib` 归一为 GZIP codec |
| PARQUET | `snappy` | **PASS** | **PASS** | |
| PARQUET | `lz4` / `lz4_raw` | **PASS** | **PASS** | 统一使用 Hive 3.1 可读的 Hadoop LZ4 帧（enum 5） |
| PARQUET | `none` / `uncompressed` | **PASS** | **PASS** | |
| PARQUET | `zstd` | **PASS** | **UNSUPPORTED_ENV** | Hive 3.1 缺少 native zstd 库（`ZStandardCompressor has not been loaded`） |

- **谓词与类型核对**：两种格式均验证 `WHERE` 过滤结果与期望行号一致，包括 `c_bool = true/false`、`c_tinyint = -128/127`、`c_double = 1.7976931348623157E308`、`c_double < 0`、`c_float < 0`、`c_dec_38_10` 满精度边界、UTF-8 字符串、`date` 边界，以及 `datetime`/`timestamp` 微秒最小/最大边界（含 ORC 统计按毫秒保守上取整，避免误剪枝）。
- **规模与特殊值**：
  - ORC：120 万行（105 万 + 15 万两个 stripe）写入后 Hive `count(*)`、行号边界 `WHERE`、boolean 全 true 的 `WHERE b = false` 返回 0、微秒时间范围过滤均正确。
  - PARQUET：4 通道 16 个文件共 40 万行，`count(*)`/`min(id)`/`max(id)`/`count(DISTINCT id)` 与边界过滤均正确。
  - `NaN`、`+Inf`、`-Inf`、`-0.0` 在 ORC 与 Parquet 写入后由 Hive 原样读回。
- **Hive 3.1 限制**：ZSTD 仅完成写入与 Go reader 校验，当前 Hive 3.1 环境不支持读取（ORC 无 ZSTD 枚举、Parquet 缺 native zstd 库）；`lz4_raw` 配置按 Hive 兼容考虑固定为 Hadoop LZ4。

## 3. 本轮实测暴露并已修复的问题

1. **`804ebfdf9`（`internal/plugins/rdbms/writer.go`）**：`Prepare` 原先在 `preSql` 之前调用 `resolveColumns`，导致在 `preSql` 中 `CREATE TABLE` 的作业报错。已调整顺序并在 SQLite / Greenplum / ClickHouse 上复测通过。
2. **`9bdc80125`（`internal/plugins/clickhouse/`）**：ClickHouse HTTP `FORMAT Native` 对 `WHERE 1=0` 返回空响应导致 `ColumnTypes()` 为空。已改为 `DESCRIBE TABLE` / `DESCRIBE (query)`，HTTP（8123）与 Native TCP（9000）均复测通过。
3. **`06bc56b2a`（`internal/plugins/hdfs/fs.go`）**：生产 HA HDFS 配置使用逻辑 `defaultFS`（如 `hdfs://yytz`）+ `hdfsSitePath`。已补齐 `hdfsSitePath` XML 与 `hadoopConfig` 解析并在真实 HA 集群上复测通过。
4. **`internal/plugins/oracle/oracle.go`**：MERGE 使用 `_t` / `_s` 作为表别名，Oracle 不接受下划线开头的未引用标识符（`ORA-00911`）；改为 `tgt` / `src`。同时将 `update(...)` 的 key 按配置列名大小写解析，避免 `update(id)` 生成不存在的小写引用标识符 `"id"`（`ORA-00904`）。已更新 `oracle_test.go`。
5. **`internal/plugins/kafka/kafka.go`**：`kafkawriter` 序列化 timestamp 时固定格式到秒，丢失微秒精度；改为非零微秒时输出 `2006-01-02 15:04:05.999999`。
6. **`internal/plugins/cassandra/cassandra.go`**：`cassandrareader` 直接扫描 `RowData.Values` 的 `*T` 目标，gocql 会把 NULL 写成 Go 零值（`false` / `0` / `""`）；改为通过 `**T` 可空目标扫描，使 NULL 正确输出为空值。
7. **`internal/plugins/tdengine/tdengine.go`**：`tdenginewriter` 字符串字面量只转义单引号，反斜杠被 TDengine SQL 解析器吞掉；改为先转义 `\` 再转义 `'`。
8. **`internal/plugins/iotdb/iotdb.go`**：`iotdbwriter` 的 REST `/rest/v2/insertTablet` 请求缺少 `is_aligned` 字段，IoTDB 2.0.12 返回 `code=305`；补充 `"is_aligned": false`。`iotdbreader` 的 table 模型误用旧版 `dataset` 字段，2.x 实际返回 `values`，已兼容两者。
9. **验证环境备注**：SQL Server / Oracle 使用外部共享实例，测试使用独立临时表 `ADDAX_NEXT_ACC_SRC` / `ADDAX_NEXT_ACC_DST`；IoTDB 2.0.12 standalone 需在 `iotdb-system.properties` 中启用 `enable_rest_service=true`（默认关闭），TDengine 默认保留期会拒绝 2000 年以前的测试时间戳。
10. **`internal/fileformat/compress.go`**：`compress=zlib` 在 `NormalizeCompress` 阶段被拒绝，导致 ORC/Parquet 无法使用常见配置名 `zlib`；现已将 `zlib` 归一为 `gzip`（ORC 映射为 ORC ZLIB，Parquet 映射为 GZIP）。
11. **`internal/fileformat/parquet.go` + `internal/plugins/hdfs/writer.go`**：Parquet writer 原先忽略作业 `column.type`，`FLOAT` 被写成 DOUBLE（Hive FLOAT reader 抛 `UnsupportedOperationException`）、整型全部写成 INT64、`DECIMAL` 写成 UTF8 字符串（Hive DECIMAL reader 报无法转换）。现按声明类型写入 `INT(8/16/32/64)`、`FLOAT`、`DOUBLE`、`BOOLEAN`、`DECIMAL(p,s)`（`FIXED_LEN_BYTE_ARRAY`）、`STRING`、`DATE`、`INT96 TIMESTAMP`、`BINARY`；`hdfsreader` 同步支持将 Parquet DECIMAL 还原为十进制文本。
12. **`github.com/wgzhao/orc-go`（提交 `434b288`）**：修复 Hive 谓词下推所需的 ORC 列统计——boolean bucket count、timestamp 毫秒边界（含微秒边界保守上取整）、tinyint 整型统计、NULL 不计入 `numberOfValues`、多 stripe 合并统计不再污染已有 stripe；修复 `decimal(p,0)` schema 解析。另因 orc-go 未记录编码级 row position，写出的 row index 会让 Hive 在超过 1 万行时 seek 越界，现已禁用 row index（`rowIndexStride=0`），保留 stripe 级统计剪枝。

## 4. 回归验证步骤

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
