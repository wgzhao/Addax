# 增量与过滤

过滤规则（`filter`）决定每次从源端读取哪些记录，渲染后会直接写入 Addax Reader 的查询条件中。

## 1. 留空或静态条件

- **留空**：不做增量过滤，按全量读取。
- **静态条件**：直接填写源端语法，可混用 [动态变量](06-dynamic-tables.md)，例如：
  - RDBMS：`updated_at >= '${biz_datetime_0_dash}'`
  - MongoDB：`{"bizDate": "${biz_date_dash}"}`
  - Elasticsearch：`{"term": {"dt": "${biz_date_dash}"}}`

## 2. `__max__<field>` 增量占位符

当过滤条件写作 `__max__<字段名>` 时，调度器会在触发执行前自动完成以下流程：

1. 查找该采集表在当前业务日期之前最近一次成功执行的业务日期（`lastBizDate`）。
2. 若同一 `lastBizDate` 已命中本地水位缓存（`collection_watermarks`），直接复用缓存值；否则向目标端探测该字段最大值（HDFS/Hive 目标配置了 HiveServer2 `url` 时自动通过 `hivereader` 查询）。
3. 将最大值渲染为目标引擎的大于条件：

| 数据源 | 配置写法 | 渲染结果示例 |
| ------ | -------- | ------------ |
| RDBMS（MySQL） | `__max__id` | `` `id` > 123456 `` |
| RDBMS（PostgreSQL） | `__max__updated_at` | `updated_at > '2026-12-30 12:00:00'` |
| RDBMS（SQL Server） | `__max__seq` | `[seq] > 42` |
| MongoDB | `__max__seq` | `{"seq":{"$gt":{"$numberLong":"123456"}}}` |
| Elasticsearch | `__max__seq` | `{"range":{"seq":{"gt":123456}}}` |

> 可通过作业变量 `__max_value__` 手动覆盖本次水位值，或设置 `__refresh_max__=true` 强制跳过缓存重新查询目标端最大值。

### 回退策略与 `WARN` 日志

以下情况会回退为对应引擎的默认全量条件（RDBMS: `1=1` / MongoDB: `{}` / Elasticsearch: `{"match_all":{}}`）：

- **首次采集**（无前置成功执行）：按全量启动，执行日志记录 `INFO:` 提示。
- **无法读取目标端最大值且无缓存水位**（如目标端不可达、返回 `NULL` 或 Hive 返回数值 `0`）：回退到默认全量条件，同时在服务端日志与**该次任务的执行日志（`stderr`）**写入明确 `WARN:`，格式如：
  `WARN: incremental filter "__max__id" fell back to 1=1: ...`
- **条件格式化失败**（如 MongoDB/ES 选择了不支持的 `binary` 字段类型）：同样回退到默认过滤并在服务端与执行日志写入 `WARN:`。

> 如在目标端看到全量扫描，请先在「任务与补数」或「实时日志」检查执行日志首行（`seq=1`）是否包含上述 `WARN:`。

## 3. RDBMS 分片与 `planTimeout`

对于大表采集，建议配置递增整数或时间类型的 `splitPk` 开启并行分片。

- `Plan()` 阶段默认 `planTimeout` 为 **`60s`**（可在 Reader 参数中显式配置 `planTimeout`，单位秒），并按建连、主键探测、每张表 `MIN/MAX` 探测隔离超时上下文。
- 当 `probeSplitPkMeta`、`queryMinMax` 或 `autoPk` 发生超时或查询报错时，引擎会**显式报错并记录耗时日志（Fail-Fast）**，不再静默吞错退化为单分片全表慢扫。
- 空表、`NULL` 边界、单值表或非可切分类型仍会安全走单分片并记录日志。
