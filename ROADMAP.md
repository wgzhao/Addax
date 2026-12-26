# Addax Go Engine (`next`) 后续开发路线图

本文档作为 `next` 分支后续迭代的开发提纲，基于当前基线（`e5118dd16`，核心列式引擎 + 28 组内置纯 Go 插件已完成，17 组完成实机/容器 E2E 准确性验证）梳理剩余工作与优先级。

> 明确边界（Non-Goals）：聚焦**纯离线批量**与**单机高并发**；不做 CDC / 流批一体，不做 Schema 演进（交由 `addax-admin`），不做分布式集群调度。

---

## P0：核心可用性与配置兼容（目标：零痛点替代 `addax.sh`）✅ 已完成

1. **CLI 参数、变量与密文体系**
   - [x] 原生支持 `-p` / `-D` 传参及 `${var}` / `${ENV}` 占位符解析（Go 原生替换，禁止经 shell 二次展开）。
   - [x] 兼容 Java 版 `${enc:...}` 加密密码解析（对齐现有生产 Job 配置），并内置 `--encrypt` 加密辅助参数。
   - [x] 支持 YAML 与带注释 JSON（JSONC）Job 文件。
   - [x] 内置常用 CLI 子命令：`--version`、`--list-plugins`、`--check`（静态配置校验）、`--dry-run`（仅执行 `Plan()` 展示分片）。
2. **`conf/core.json` 兼容加载**
   - [x] 实现 `CLI 参数 > Job 文件 > conf/core.json > 内置默认值` 优先级链。
   - [x] 兼容加载有效配置项：`common.column.*`、`speed`、`byteCapacity`、`reportInterval`、`taskGroup.channel`、`core.server`；静默忽略已废弃的 `entry.jvm` 及旧轮询/队列参数。
3. **核心引擎能力补齐与单元测试**
   - [x] 补齐核心包单元测试：`internal/columnar`、`internal/config`、`internal/checkpoint`、`internal/engine` 及 `cmd/addax`。
   - [x] 实现限速控制（`speed.byte` / `speed.record` 令牌桶）与周期性进度汇报（`reportInterval`）。
   - [x] 实现脏数据容忍策略（`errorLimit.record` / `errorLimit.percentage`），默认保持 Fail-Fast。
   - [x] 端到端断点续传（`--resume`）与幂等性实测：验证中途 kill 后续传不丢不重，已完成作业二次 `--resume` 安全幂等。

---

## P1：插件生产化加固与 E2E 全覆盖

1. **补齐剩余 11 组插件的真实容器 E2E 准确性验证**
   - 逐一覆盖 [e2e/ACCURACY_MATRIX.md](e2e/ACCURACY_MATRIX.md) 中当前为 `UNIT_ONLY` 的数据源：
     - RDBMS：`sqlserver`、`oracle`
     - OLAP：`doris`、`starrocks`、`databend`
     - 传输：`ftp`（FTP / SFTP）
     - NoSQL / TSDB / MQ：`kafka`、`cassandra`、`influxdb2`、`tdengine`、`iotdb`
2. **高频生产特性补齐**
   - **列式文件格式与压缩**：为 `hdfs`、`s3`、`txtfile` 体系增加纯 Go **Parquet / ORC** 读写，以及 **Snappy / Zstd** 压缩支持（如生产 HDFS 任务常用的 `compress: "SNAPPY"`）。
   - **企业安全认证**：为 `hdfs` / `hive` 补齐 Kerberos 认证支持。
   - **RDBMS 分片与边界加固**：完善 `splitPk`（字符串、日期、数据倾斜采样分片）、多库多表并发、各库全类型跨时区边界矩阵回归（对齐 MySQL / PostgreSQL 0 差异标准）。
   - **轻量化 Transformer**：支持高频内置字段转换（`dx_substr`、`dx_replace`、`dx_filter`、`dx_pad` 等）。

---

## P1：长尾数据源接入 — 共享 `addax-jdbc-bridge`

针对强依赖厂商专有 JDBC 驱动或 CGO 的长尾数据源（达梦 DM、人大金仓 Kingbase、OceanBase 专有特性、DB2、Sybase、HBase/Phoenix 等），避免为单机上百个并发任务拉起上百个 JVM：

1. 设计并实现独立常驻/按需拉起的共享 JVM 守护进程 `addax-jdbc-bridge`（通过 Unix Domain Socket / gRPC 与主进程通信，传输列式 Batch 帧）。
2. Go 侧提供统一的 `jdbcbridgereader` / `jdbcbridgewriter`（或按插件名透明路由），保持主二进制 `CGO_ENABLED=0` 零污染。
3. 支持多任务并发复用同一 JVM 连接池与内存隔离。

---

## P2：工程化、CI 自动化与 CalVer 发布

1. **E2E 自动化回归**：将 `e2e/` 套件适配 Go 二进制，接入自托管/CI 定期跑核心准确性与性能回归，自动更新 `e2e/ACCURACY_MATRIX.md`。
2. **多平台静态发布流水线**：
   - 采用日期版本号（CalVer，如 `2026.05`）发布 `next` 尝鲜版，与 `master` 分支 Java 6.x 并行共存。
   - GitHub Actions 自动构建 `linux/amd64`、`linux/arm64`、`darwin/arm64`、`windows/amd64` 静态二进制、SHA256 校验与精简 Alpine Docker 镜像，并同步更新 `CITATION.cff` 版本号。
3. **文档与迁移指南**：在 `addax-docs` 中补齐 Go 引擎使用文档、与 Java 6.x 的配置差异表及迁移手册。
