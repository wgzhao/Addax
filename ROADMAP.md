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

1. **补齐剩余插件（`databend`）的真实容器 E2E 准确性验证**
   - [x] `sqlserver`、`oracle`、`starrocks`、`doris`、`ftp`（FTP / SFTP）、`kafka`、`cassandra`、`influxdb2`、`tdengine`、`iotdb` 已完成实机/容器验证，详见 [e2e/ACCURACY_MATRIX.md](e2e/ACCURACY_MATRIX.md)。
   - [ ] 剩余 `databend` 待提供现成镜像后补齐。
2. **高频生产特性补齐**
   - [x] **列式文件格式与压缩**：新增共享 `internal/fileformat` 包，为 `hdfs`、`s3`、`txtfile` 补齐纯 Go **Snappy / Zstd** 压缩，为 `hdfs` 补齐纯 Go **Parquet / ORC** 读写。
   - [x] **企业安全认证**：为 `hdfs` 补齐纯 Go Kerberos 认证（Keytab / Ticket Cache / SPN / DataTransferProtection，基于 `wgzhao/hdfs` + `gokrb5/v8`）；`hive` 显式校验 `haveKerberos`（纯 Go `hive-go` 暂不支持，需 Kerberos 时走 `addax-jdbc-bridge`）。
   - [x] **RDBMS 分片与边界加固**：补齐 `splitPk` 整数/日期轻量 `MIN/MAX` range 分片、可空主键独立 `IS NULL` 分片、以及多库多表并发连接池（已移除全表 `ORDER BY` 采样的 `splitMode: "sample"`，见 #1847）。
   - [x] **轻量化 Transformer**：新增 `internal/transformer` 流水线，内置 `dx_substr`、`dx_replace`、`dx_filter`、`dx_pad`、`dx_trim`、`dx_lower`、`dx_upper`、`dx_md5`。

---

## P1：长尾数据源接入 — 共享 `addax-jdbc-bridge` ✅ 已实现基础框架

针对强依赖厂商专有 JDBC 驱动或 CGO 的长尾数据源（达梦 DM、人大金仓 Kingbase、OceanBase 专有特性、DB2、Sybase、HBase/Phoenix 等），避免为单机上百个并发任务拉起上百个 JVM：

1. [x] 实现零外部依赖常驻 JVM 守护进程 [bridge/jdbc-bridge/AddaxJdbcBridge.java](bridge/jdbc-bridge/AddaxJdbcBridge.java)（动态加载 `--drivers-dir` 厂商 JDBC JAR，多任务共享单 JVM）。
2. [x] Go 侧实现 `internal/plugins/jdbcbridge`（支持 HTTP/TCP 与 Unix Domain Socket `unix://`），注册 `jdbcbridgereader`/`jdbcbridgewriter` 及 `dm`/`kingbase`/`db2`/`sybase`/`oceanbase`/`hana`/`rdbms` 透明路由，保持主二进制 `CGO_ENABLED=0` 零污染。
3. [x] 连接池限流与按需自动拉起守护进程：Java 守护进程内置零依赖分数据源有界连接池（`--max-pool-size` / `--max-total-conns` / 空闲连接驱逐 / `--idle-exit-sec` / HTTP `429` 限流与 `/health` 指标）；Go 客户端支持跨进程防并发风暴按需自动拉起与 `429` 指数退避重试。
4. [ ] 达梦 / 人大金仓实机 E2E 验证（待有实机环境后补齐）。

---

## P2：工程化、CI 自动化与 CalVer 发布

1. **E2E 自动化回归**：将 `e2e/` 套件适配 Go 二进制，接入自托管/CI 定期跑核心准确性与性能回归，自动更新 `e2e/ACCURACY_MATRIX.md`。
2. **多平台静态发布流水线**：
   - 采用日期版本号（CalVer，如 `2026.05`）发布 `next` 尝鲜版，与 `master` 分支 Java 6.x 并行共存。
   - GitHub Actions 自动构建 `linux/amd64`、`linux/arm64`、`darwin/arm64`、`windows/amd64` 静态二进制、SHA256 校验与精简 Alpine Docker 镜像，并同步更新 `CITATION.cff` 版本号。
3. **文档与迁移指南**：在 `addax-docs` 中补齐 Go 引擎使用文档、与 Java 6.x 的配置差异表及迁移手册。
