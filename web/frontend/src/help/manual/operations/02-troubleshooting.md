# 故障排查与常见问题

先确认问题所在层级：`addax-server` 参数与数据库、Worker 连接与并发槽位、Addax 引擎 `Plan()`/读取阶段、目标端契约/类型映射、或增量水位与日历配置。

## `addax-server` 常用启动参数

| 参数 | 默认值 | 说明 |
| ---- | ------ | ---- |
| `--listen` | `:8080` | HTTP 监听地址 |
| `--data-dir` | `./data` | SQLite 数据库与状态目录 |
| `--dsn` | 空 | 显式指定 SQLite 文件路径或 `postgres://...`（覆盖 `--data-dir`） |
| `--local-worker` | `true` | 是否随 `addax-server` 启动内置本地 Worker |
| `--local-worker-slots` | `20` | 内置本地 Worker 最大物理并发槽位 |
| `--worker-token` | 空 | Worker WebSocket 注册共享令牌（环境变量 `ADDAX_WORKER_TOKEN`） |
| `--auth` | `false` | 开启 JWT 认证与 RBAC（环境变量 `ADDAX_AUTH_ENABLED=true`） |
| `--web-dir` | 空 | 可选外部前端静态资源目录（覆盖内嵌 UI） |

## RDBMS 大表 `Plan()` 超时或报错

- **现象**：任务在准备阶段失败，日志包含 `planTimeout`、`probeSplitPkMeta`、`queryMinMax` 或 `autoPk` 超时/报错。
- **原因**：新版 RDBMS Reader 将默认 `planTimeout` 设为 `60s`，并对建连、主键探测、每张表 `MIN/MAX` 探测隔离上下文；探测失败时会**显式报错（Fail-Fast）**，避免静默回退单分片全表慢扫。
- **处理**：
  1. 检查 `splitPk` 列是否存在索引，避免在无索引大字段上执行全表 `MIN/MAX`。
  2. 在 Reader 参数中按需增大 `planTimeout`（单位：秒，如 `120`）。
  3. 排查源库负载、锁等待及网络延迟。

## 增量任务出现了全量扫描（`1=1` / `{}` / `match_all`）

- **排查步骤**：在「任务与补数」或「实时日志」打开该次执行日志，检查**第一条日志（`seq=1`，`stderr`）**是否包含：
  `WARN: incremental filter "__max__..." fell back to 1=1: ...`
- **常见原因**：
  - 首次执行（无前置成功记录）：日志为 `INFO:`，属预期行为。
  - 未配置目标端、目标端不可达、Hive/HDFS 返回 `NULL` 或 `0`：检查目标端连通性与 HiveServer2 `url`。
  - 字段类型不被 MongoDB/ES 增量格式化支持（如 `binary`）：改用数值、日期或 `keyword` 递增字段。

## Worker 未在线或任务长时间排队

1. 打开「运行监控 → [系统状态](/status)」确认是否有匹配的在线 Worker。
2. 检查采集源/目标端的 `workerLabels` 是否与 Worker 的 `--local-worker-labels` / 标签匹配。
3. 检查是否触达 `maxConcurrency`（源级并发上限）或 `effectiveSlots`（节点权重折算后的生效槽位）。
4. 远端 Worker 连接失败时，核对 `--worker-token` 与网络防火墙配置。

## 接口返回 `403 PASSWORD_CHANGE_REQUIRED`

账号仍在使用默认密码或被管理员标记为待改密。访问 `/force-change-password` 完成修改后再操作控制台或重新调用 API。

## 交易日历同步返回 `FALLBACK` 警告

外部交易日历接口不可达或超时（默认 `15000` ms）。此时系统仅做**增量补充**（工作日排除元旦 1 月 1–3 日及国庆 10 月 1–7 日），不会删除已有数据。请检查 `--trade-calendar-url` 网络连通性或联系管理员手动校对节假日。

## 修改了类型映射但预览结果没变化

- `2011` 字典规则**仅对 HDFS/Hive 目标生效**，不作用于 MySQL/PostgreSQL/Oracle/ClickHouse/Doris 等非 Hive 方言。
- 请在「系统配置 → **类型映射**」修改（字典 `2011` 已从「字典与模板」隐藏），保存后会立即刷新缓存。
- 对已存在的采集表，需重新触发预览或字段映射刷新才能看到新类型。

## 常见问题速查

### 旧版 Java `addax-admin` 的 `CONCURRENT_LIMIT` 和环境变量 `WEIGHT` 去哪了？

- `CONCURRENT_LIMIT` 已移除，统一使用 `--local-worker-slots`（内置 Worker）或 `addax worker --max-slots`（独立 Worker），默认值已由 `4` 调整为 **`20`**。
- 启动期环境变量 `WEIGHT` 已被「系统配置 → **节点并发权重**」（`NODE_WEIGHTS`）替代，支持运行时动态调节且无需重启节点。

### 停采（暂停）、源停用和下线有什么区别？

- **暂停**：仅暂停单张表，可随时恢复，历史保留。
- **源/目标停用**：暂停该源/目标下所有关联采集表的定时调度，重新启用即可恢复。
- **下线**：移出常规列表与调度但保留历史和五元组路由占用；如需再次启用同一张表，应**重新上线**原下线定义而非新建。
