# 快速上手

本文用一条最短路径完成第一次离线采集：启动 `addax-server` → 登录并改密 → 配置采集源与目标端 → 批量创建采集表 → 发起采集并查看日志。

## 1. 启动与登录

`addax-server` 默认以单二进制启动，内置 SQLite（`--data-dir ./data`）和本地 Worker（默认开启，并发槽位 `20`），无需额外部署 Redis、Quartz 或独立数据库：

```bash
./bin/addax-server --listen :8080 --data-dir ./data
```

如需启用账号登录与 RBAC 权限控制，追加 `--auth`（或设置环境变量 `ADDAX_AUTH_ENABLED=true`）：

```bash
./bin/addax-server --listen :8080 --data-dir ./data --auth --jwt-secret <random-secret>
```

> 启用 `--auth` 且用户表为空时，默认创建管理员账号 `admin` / `admin123`（可通过 `--admin-user` / `--admin-password` 或 `ADDAX_ADMIN_USER` / `ADDAX_ADMIN_PASSWORD` 覆盖）。使用默认密码登录会跳转至强制改密页面，修改后方可进入控制台。

未启用 `--auth` 时，控制台处于**免认证模式**（顶部栏会显示提示徽标），适合本地调试或受控内网环境。

## 2. 配置采集源

1. 打开「采集配置 → [采集源](/source)」，点击新建。
2. 填写名称、选择 Reader 插件（如 `mysqlreader`、`postgresqlreader`、`oraclereader`、`sqlserverreader`、`mongodbreader`、`elasticsearchreader` 等）与连接配置 JSON。
3. 可选配置：
   - **默认调度时间**（`HH:mm` 或 5 字段 Cron）与**调度日历**（自然日 / 工作日 / 交易日）
   - **源级最大并发**（`maxConcurrency`，防止压垮业务库）
   - **Worker 标签**（`workerLabels`，将采集任务路由到指定节点）
4. 保存前建议执行连通性测试，确认凭据与网络可达。

## 3. 配置目标端

1. 打开「采集配置 → [目标端](/target)」，点击新建。
2. 选择 Writer 插件（如 `hdfswriter`、`mysqlwriter`、`postgresqlwriter`、`doriswriter`、`clickhousewriter` 等）与连接配置 JSON。
3. 目标端归类为两大 `targetFamily`：`HDFS`（含 Hive/HDFS 数仓表）或 `RDBMS`（关系型与 OLAP 库）。
4. 详情见 [采集源与目标端](03-sources-targets.md)。

## 4. 批量创建采集表

进入「采集配置 → [采集表](/table)」，点击新增进入 [五步向导](/table/batch-add)：

1. **选择采集路由**：选择采集源、源库、目标端、目标库。
2. **选择采集表**：探测并勾选待接入的源表或集合/索引。
3. **配置目标策略**：设置 `MANAGED` / `EXTERNAL` 模式、写入模式（`overwrite` / `append` / `nonConflict`）、分区绑定等。
4. **预览与校验**：逐表审查目标表结构、字段映射与告警/阻断原因。
5. **创建结果**：批量提交并查看每张表的创建结果。

## 5. 发起采集与观察

- 在「采集表」列表或表详情页手动触发一次采集，或在「运行监控 → [任务与补数](/task)」查看执行状态。
- 实时输出见「运行监控 → [实时日志](/logs)」，失败原因见「运行监控 → [错误中心](/failures)」。
- 首页「[概览](/)」提供运行总览、健康与来源、耗时与 SLA 三个维度看板。

下一步建议阅读 [核心概念](02-concepts.md) 与 [调度、切日与并发](08-scheduling.md)。
