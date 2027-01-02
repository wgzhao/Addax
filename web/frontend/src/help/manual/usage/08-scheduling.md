# 调度、切日与并发

`addax-server` 内置轻量级调度器（无需外部 Quartz 或 Redis），负责采集表的日常 Cron 触发、切日表结构刷新与状态重置，以及面向 Worker 节点的并发调度。

## 调度优先级

- 采集表自身的 `scheduleCron` / `calendar` 为空时，自动继承所属**采集源**的默认配置。
- 支持 `HH:mm`（每日固定时刻）或标准 5 字段 Cron 表达式。
- 定时调度仅会触发**未下线、未暂停（`paused=false`）、所属源与目标均已启用、且不处于 `U`（待更新表结构）状态**的采集表。

## 切日与系统参数

在「系统管理 → [系统配置](/settings) → **基础参数**」中维护以下调度关键参数（底层为字典 `1000`）：

| 参数 | 说明 |
| ---- | ---- |
| `SWITCH_TIME` | 每日切日时间（`HH:mm`），到点触发切日流程（表结构刷新 → 将到期日历的采集表重置为 `N`） |
| `TIMEZONE` | 调度与业务日期计算时区（IANA 名称，如 `Asia/Shanghai`） |
| `SCHEMA_REFRESH_TIMEOUT` | 切日阶段表结构刷新超时秒数 |
| `NODE_WEIGHTS` | 节点并发权重 JSON 对象（主机名或 `workerId` 到 `[0.0, 1.0]` 权重的映射） |

在「系统配置 → **切日状态**」可查看最近切日记录、刷新成功/变更/失败数量，并支持手动触发。

## 日历与交易日历外部同步

在「系统配置 → **日历维护**」中可维护 `WORK_DAY` 与 `TRADE_DAY` 日历。针对 `TRADE_DAY` 提供「**年度补全交易日历**」功能（仅管理员可用）：

- 支持年份范围 `2000..2100`。
- 通过 `--trade-calendar-url`（或 `ADDAX_TRADE_CALENDAR_URL`）对接外部交易日历接口，超时由 `--trade-calendar-timeout-ms`（默认 `15000` ms）控制。
- **权威同步（`SSE`）**：以接口返回结果为准，增删同步校准全年交易日。
- **兜底补全（`FALLBACK`）**：外部接口不可达时，仅增量补充工作日（排除元旦 1 月 1–3 日及国庆 10 月 1–7 日），并返回告警提示，不删除已有记录。

## 并发模型与节点权重

并发控制由三层组成：

1. **Worker 物理槽位上限**：
   - 内置本地 Worker：`--local-worker-slots`（默认 **`20`**）。
   - 独立远端 Worker：`addax worker --max-slots`（默认 **`20`**）。
   - 旧版 Java 的 `CONCURRENT_LIMIT` 参数已移除，统一用 `--max-slots` / `--local-worker-slots` 表达节点物理并发度。
2. **动态节点权重（`NODE_WEIGHTS`）**：
   - 在「系统配置 → **节点并发权重**」卡片按主机名（优先）或 `workerId` 动态调整，保存后立即失效缓存（默认 TTL 30s），无需重启节点。
   - 生效并发槽位计算公式：
     `effectiveSlots = max(1, floor(maxSlots * weight))`
   - 调度器选择 Worker 时严格限制 `activeSlots < effectiveSlots`，并按实时负载率 `activeSlots / effectiveSlots` 选择相对最空闲的节点。
3. **源级最大并发（`maxConcurrency`）**：防止单个业务库被过多并发任务打满；可在「采集源」中配置。

> 「[系统状态](/status)」和首页看板展示的总槽位均按 `effectiveSlots` 汇总。
