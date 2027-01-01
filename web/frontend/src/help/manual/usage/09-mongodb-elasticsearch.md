# MongoDB 与 Elasticsearch 采集

MongoDB 和 Elasticsearch 当前均**仅作为采集源（Reader）**，采集后的文档统一写入 HDFS/Hive 或关系型/OLAP 目标端。

## MongoDB 采集

### 支持范围

- 采集源连接配置中的数据库是默认库；新增采集表时可以按需选择实际源数据库，因此同一采集源可接入多个数据库下的集合。
- 一张采集表对应一个集合（collection）；多个集合请批量勾选或分别创建。

### 过滤与增量

- 静态过滤使用 MongoDB JSON 查询语法，支持混用 `${biz_*}` 等日期变量。
- `__max__<field>` 会自动渲染为 MongoDB Extended JSON 并保留 BSON 类型，例如：
  `{"seq":{"$gt":{"$numberLong":"123456"}}}`
- 若对不支持的类型（如 `binary`）配置 `__max__`，渲染阶段会安全回退到 `{}` 并在执行日志（`stderr`）写入 `WARN:` 提示。

## Elasticsearch 采集

### 支持范围

- 一张采集表对应一个索引或别名（alias）。
- Elasticsearch 没有传统数据库层级，在批量新增采集表的「选择采集路由」步骤中选择逻辑命名空间 `indices` 即可探测集群索引与别名。

### 过滤与增量

- 静态过滤使用 Elasticsearch Query DSL JSON。
- `__max__<field>` 会自动渲染为 `range` 查询，例如：
  `{"range":{"seq":{"gt":123456}}}`
- 对于不支持的字段类型（如 `binary`），渲染阶段会回退到 `{"match_all":{}}` 并在服务端日志与执行日志（`stderr`）输出明确的 `WARN:` 信息。

## 类型映射建议

MongoDB 文档与 Elasticsearch 索引写入 Hive/HDFS 时，嵌套对象、数组和半结构化字段会优先匹配「系统配置 → 类型映射」（字典 `2011`），未命中则落入默认类型规则。建议在批量新增向导第 4 步「预览与校验」中逐列确认目标类型。
