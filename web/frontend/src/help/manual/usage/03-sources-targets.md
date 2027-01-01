# 采集源与目标端

在「采集配置 → [采集源](/source)」和「采集配置 → [目标端](/target)」中管理所有读写端点。

## 采集源（Reader）

采集源定义“从哪里读取数据”，同时作为默认调度策略、权限授权边界与源级并发控制的载体。

### 关键字段

| 字段 | 说明 |
| ---- | ---- |
| 名称 | 唯一可读标识，采集表下拉框按名称字典序排列 |
| 插件 | Reader 插件名，如 `mysqlreader`、`postgresqlreader`、`oraclereader`、`sqlserverreader`、`mongodbreader`、`elasticsearchreader`、`hivereader` 等 |
| 连接配置（JSON） | 直接对应 Addax Reader 参数（如 `jdbcUrl`、`username`、`password` 等） |
| 启用状态（`enabled`） | 关闭后，该源下所有采集表暂停定时调度（视图归入「已暂停」） |
| 默认调度（`scheduleCron`） | `HH:mm`（如 `03:00`）或标准 5 字段 Cron 表达式；采集表留空时继承此配置 |
| 调度日历（`calendar`） | 默认自然日（`NATURAL_DAY`），可选工作日（`WORK_DAY`）或交易日（`TRADE_DAY`） |
| 源级并发上限（`maxConcurrency`） | 限制同一时刻该源上允许并发执行的任务数，`0` 表示不限制 |
| Worker 标签（`workerLabels`） | 键值标签，调度时仅派发给包含对应标签的 Worker 节点 |

### 连通性与元数据探测

保存或编辑采集源时，控制台会通过统一探测接口执行连通性校验与表/字段发现；若配置了 `workerLabels`，探测请求会自动代理到匹配的远端 Worker 上执行，以复用目标网络环境。

## 目标端（Writer）

目标端定义“将数据写入哪里”。

| 字段 | 说明 |
| ---- | ---- |
| 名称 | 目标端可读名称 |
| 插件 | Writer 插件名，如 `hdfswriter`、`mysqlwriter`、`postgresqlwriter`、`doriswriter`、`clickhousewriter`、`oraclewriter`、`sqlserverwriter` 等 |
| `targetFamily` | `HDFS` 或 `RDBMS`，决定分区绑定、类型映射及契约校验分支 |
| 默认目标端（`isDefault`） | 批量新增向导中默认预选的目标端 |
| 连接配置（JSON） | 对应 Addax Writer 参数；HDFS 目标如配置 HiveServer2 `url`，增量 `__max__` 查询会自动路由到 `hivereader` |
| Worker 标签（`workerLabels`） | 用于指定执行目标探测与写入的 Worker 节点 |

## 凭据与权限说明

- 采集源与目标端连接配置中的密码字段在写入 `executions.jobSnapshot` 时会**自动脱敏**，不会在执行快照或前端预览中以明文暴露。
- 启用 `--auth` 后，普通用户（`user`）仅可查看和操作已授权采集源下的采集表、执行与日志；详见 [账号、权限与安全](11-access-control.md)。
