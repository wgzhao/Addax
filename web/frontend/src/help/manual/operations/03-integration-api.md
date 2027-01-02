# 外部集成：表采集状态查询接口

下游数据加工系统或调度编排工具可以在加工前调用本接口，批量确认一张或多张表是否已完成采集。

## 接口地址与鉴权

- `POST /api/v1/integration/collection-status`（推荐，适合批量查询）
- `GET /api/v1/integration/collection-status?tables=ods.orders,ods.users&bizDate=2026-12-30`（便捷查询）
- **当前阶段免认证**：接口在控制面鉴权中间件中显式放行，无需 Bearer Token。
- **最小暴露原则**：响应仅返回采集状态相关字段，不包含数据源连接信息、凭据、错误堆栈或任务快照；且不写入审计日志，避免高频轮询刷库。

## 请求参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| ---- | ---- | ---- | ------ | ---- |
| `tables` | `string[]` | 是 | — | 待查询表标识列表（1~200 个，自动去重与去首尾空格） |
| `bizDate` | `string` | 否 | 当前业务日 | 格式 `YYYY-MM-DD`。不传时按 `CalendarService` 全局当前业务日判定 |
| `matchBy` | `string` | 否 | `target` | 匹配维度：`target`（目标表）、`source`（源表）、`id`（采集表 ID）、`auto`（依次尝试 `id` → `target` → `source` → `name`） |
| `targetId` | `string` | 否 | 空 | 按目标数据源 ID 过滤，用于消除多目标同名表歧义 |
| `sourceId` | `string` | 否 | 空 | 按源数据源 ID 过滤，用于消除多源同名表歧义 |

## 请求示例

```bash
# POST 批量查询（默认按目标表名匹配）
curl -X POST http://localhost:8080/api/v1/integration/collection-status \
  -H 'Content-Type: application/json' \
  -d '{
    "tables": ["ods.orders", "ods.users"],
    "bizDate": "2026-12-30"
  }'

# GET 便捷查询
curl "http://localhost:8080/api/v1/integration/collection-status?tables=ods.orders,ods.users"
```

## 响应示例

```json
{
  "bizDate": "2026-12-30",
  "checkedAt": 1767363840000,
  "allReady": false,
  "summary": {
    "total": 2,
    "completed": 1,
    "pending": 0,
    "running": 1,
    "failed": 0,
    "notFound": 0,
    "ambiguous": 0
  },
  "items": [
    {
      "input": "ods.orders",
      "collectionId": "col-xxx",
      "targetTable": "ods.orders",
      "sourceTable": "public.orders",
      "bizDate": "2026-12-30",
      "ready": true,
      "status": "COMPLETED",
      "rawStatus": "Y",
      "finishedAt": 1767362000000
    },
    {
      "input": "ods.users",
      "collectionId": "col-yyy",
      "targetTable": "ods.users",
      "sourceTable": "public.users",
      "bizDate": "2026-12-30",
      "ready": false,
      "status": "RUNNING",
      "rawStatus": "R",
      "finishedAt": 0
    }
  ]
}
```

## 状态枚举与判定口径

- **指定 `bizDate` 时**：直接基于 `executions` 表该 `(collection_id, biz_date)` 的执行记录判定（包含 `fillback` 补数）：
  1. 存在 `succeeded` → `COMPLETED`（`ready: true`）
  2. 否则存在 `pending` / `dispatched` / `running` → `RUNNING`
  3. 否则最新为 `failed` → `FAILED`
  4. 否则 → `PENDING`
- **未指定 `bizDate` 时**：结合当前 `collections.collection_status` 与当前业务日的活跃执行状态判定。
- **停采/退役优先**：已停采（`PAUSED`）或已退役（`RETIRED`）的表始终返回 `ready: false`。
- **同名歧义保护**：命中多张采集表时返回 `AMBIGUOUS` 并附带 `candidates` 候选列表，不会随机返回某一张。

| `status` | `ready` | 含义 |
| -------- | ------- | ---- |
| `COMPLETED` | `true` | 该业务日期已采集完成 |
| `RUNNING` | `false` | 排队中 / 执行中 |
| `FAILED` | `false` | 执行失败 |
| `PENDING` | `false` | 尚未开始 / 无执行记录 |
| `WAIT_SCHEMA` | `false` | 等待 Schema 变更处理 |
| `PAUSED` | `false` | 采集表已停采 |
| `RETIRED` | `false` | 采集表已退役 |
| `NOT_FOUND` | `false` | 未找到对应表 |
| `AMBIGUOUS` | `false` | 命中多张同名表，需补充 `schema` 或 `targetId`/`sourceId` |

## HTTP 状态码约定

- 查询正常执行时始终返回 `200 OK`（即使 `allReady: false` 或存在 `NOT_FOUND` / `AMBIGUOUS`），方便下游轮询判断；
- 仅在参数非法（空 `tables`、超过 200 条、非法 `bizDate` 或 `matchBy`、JSON 语法错误）时返回 `400 Bad Request`。
