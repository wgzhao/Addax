# 动态表名与日期变量

动态表名和分区表达式支持 `${变量}` 占位符。任务触发时，调度器会根据当前采集表的调度日历（`NATURAL_DAY` / `WORK_DAY` / `TRADE_DAY`）与业务日期（`bizDate`）生成确定值，并冻结写入执行快照。

## 快捷入口

在编辑采集表时，可通过「**动态变量与增量过滤帮助**」弹窗快速搜索、筛选并一键复制全部日期变量。

## 日期变量分组

| 前缀 | 含义 |
| ---- | ---- |
| `biz_*` | 当前任务绑定的业务日期（手工指定 `bizDate` 或补数时随目标日期变化） |
| `nature_*` | 自然日基准日期 |
| `work_*` | 工作日基准日期（参考 `WORK_DAY` 日历） |
| `trade_*` | 交易日基准日期（参考 `TRADE_DAY` 日历） |
| `curr_*` | 执行快照实际生成的当前时刻 |

## 常用后缀与格式

`biz`、`nature`、`work`、`trade` 四个前缀均支持以下后缀：

| 后缀 | 格式 | 示例 |
| ---- | ---- | ---- |
| `date_short` | `yyyyMMdd` | `20261230` |
| `date_dash` | `yyyy-MM-dd` | `2026-12-30` |
| `year` | `yyyy` | `2026` |
| `month` / `short_month` | `MM` / `M` | `12` / `12` |
| `day` / `short_day` | `dd` / `d` | `30` / `30` |
| `ym` / `short_ym` | `yyyyMM` / `yyyyM` | `202612` / `202612` |
| `datetime_short` | `yyyyMMddHHmmss` | `20261230140530` |
| `datetime_dash` | `yyyy-MM-dd HH:mm:ss` | `2026-12-30 14:05:30` |
| `datetime_0_short` | `yyyyMMdd000000` | `20261230000000` |
| `datetime_0_dash` | `yyyy-MM-dd 00:00:00` | `2026-12-30 00:00:00` |

`curr_*` 支持：`curr_date_short`、`curr_date_dash`、`curr_datetime_short`、`curr_datetime_dash`、`curr_datetime_0_short`、`curr_datetime_0_dash`。

## 使用示例

```text
# 按日分表的源表名
t_order_${biz_date_short}

# 按月分表的源表名
t_log_${biz_ym}

# 分区绑定值（如 HDFS/Hive 分区列 dt）
${biz_date_dash}

# 静态日期过滤条件（RDBMS）
biz_date = '${biz_date_dash}'
```

## 时区说明

所有业务日期计算均基于系统配置的时区（`TIMEZONE`，可在「系统配置 → 基础参数」维护，默认 IANA 时区）。执行引擎内部统一以 UTC 微秒语义处理列式时间字段，避免依赖宿主机 `time.Local`。
