# Addax Admin Frontend (`web/frontend`)

## 1. 技术栈锁定

| 层 | 选型 | 版本约束 | 说明 |
| --- | --- | --- | --- |
| 运行时 | React | `^19` | 纯函数组件 + Hooks |
| 语言 | TypeScript | `^5.9` | `strict: true`，唯一静态真相是 `tsc --noEmit` |
| 构建 | Vite | `^7` | 输出 `../static`（`emptyOutDir: true`），供 `web/embed.go` (`-tags embed_web`) 嵌入 |
| 路由 | React Router | `^7` | 显式 `createBrowserRouter`（禁止自动路由插件） |
| 样式 | Tailwind CSS | `^4` (`@tailwindcss/vite`) | 纯 CSS `@theme` 变量驱动，无 `tailwind.config.js` / `postcss.config.js` |
| UI 组件 | shadcn/ui 模式（Radix UI） | 源码位于 `src/components/ui/` | 组件源码在仓库内维护，禁止引入 Vuetify / Ant Design 等黑盒组件库 |
| 图标 | `lucide-react` | 按需 SVG | 禁止引入 `@mdi/font` 等字体图标包 |
| 数据请求 | `@tanstack/react-query` | `^5` | 配合 `src/lib/api.ts`（原生 `fetch`，无 Axios） |
| 表格 | `@tanstack/react-table` | `^8` | 通过 `src/components/common/data-table.tsx` 统一封装（支持 `manualPagination`） |
| Toast | `sonner` | `^2` | 统一通过 `toast.success/error/info/warning` 提示 |
| 单元测试 | Vitest | `^3.2` | `environment: 'node'`，无 `jsdom` / 组件快照重依赖，CI `web-build` 自动执行 |

## 2. 视觉与主题 Token 原则

- **先默认，后定制**：字体直接使用 Tailwind / 浏览器默认栈；暂不复制 `addax-admin` 的 CJK 覆盖 CSS 或 SCSS。仅当实际视觉体验不足时再针对性调整。
- **复用交互而非样式**：从 `../addax-admin/frontend` 只复用经过生产验证的**交互逻辑与业务规则**（如 URL 自动推断插件、Doris vs MySQL 区分、EXTERNAL 禁 DDL、脱敏密钥回填、测试通过后才允许启用告警通道），不绑定其 Vuetify 视觉样式。
- **唯一语义色 Token**：所有颜色、圆角、边框、阴影只在 `src/index.css` 的 `:root` 与 `.dark` 中定义（OKLCH 语义色：`background` / `foreground` / `card` / `popover` / `primary` / `secondary` / `muted` / `accent` / `destructive` / `border` / `input` / `ring` / `success` / `warning` / `info`）。
- **禁止硬编码色值**（日志终端等深色独立区域除外）：组件一律使用 Tailwind 语义类（如 `bg-card`、`text-muted-foreground`、`border-border`、`bg-primary`），确保亮暗色和 Radix Portal 天然一致。
- **暗色模式**：由 `<html>` 上的 `.dark` class 驱动（`@custom-variant dark (&:where(.dark, .dark *));`）。
- **零重依赖拓展**：看板图表使用纯 CSS/Tailwind 轻量渲染；帮助中心使用纯 React JSX Markdown 渲染器（禁止 `dangerouslySetInnerHTML`）。

## 3. 目录与代码约定

```text
src/
  components/ui/       # shadcn/ui 基础原子组件（Button/Card/Dialog/Input/Select/Table/Tabs...）
  components/common/   # 业务通用组件（PageHeader/DataTable/StatusBadge/ConfirmDialog/HistoryCleanupDialog/ExecutionJobDialog）
  components/help/     # 零依赖 Markdown 渲染器
  components/table/    # 采集表相关组件（Batch 向导步骤、TargetOptionsEditor）
  help/                # 内建帮助手册（13 篇重写章节）与 slug 生成器 + __tests__/
  hooks/               # AuthProvider / ThemeProvider 等上下文与 hooks
  layouts/             # AppLayout（顶栏/抽屉/页脚）
  lib/                 # utils.ts (cn)、api.ts、format.ts、plugin-detect.ts、collection-plan.ts、target-options.ts、csv.ts + __tests__/
  pages/               # 显式路由页面组件（含 insights.tsx、help.tsx、force-change-password.tsx 等）
  services/            # 按领域对接 /api/v1/*
  types/               # TypeScript 模型定义（ID 一律为 string，时间戳为 Unix 毫秒 number）
  router.tsx           # 显式路由表与权限守卫
  index.css            # Tailwind + 语义色 Token
```

## 4. 关键契约、UI 习惯与禁止项

- **API 前缀与错误格式**：统一 `/api/v1/*`；错误响应读取 `{ error: string, errorCode?: string }`。
- **双模式认证与强制改密**：启动时调用 `GET /api/v1/auth/me` 探测 `authEnabled`：
  - `authEnabled === false`：免登录直进控制台，默认具备管理员能力；`/login` 与 `/account` 重定向回 `/`。
  - `authEnabled === true`：完整 JWT + RBAC + 源级 `OPERATE` 权限（通过 `useAuth().canOperateSource(sourceId)` 判断）；遇到 `403 PASSWORD_CHANGE_REQUIRED` 全局跳转 `/force-change-password`；探测失败必须 fail-closed。
- **下拉与列表展示约定**：
  - 采集源、目标端下拉框一律按**名称**（`localeCompare(..., 'zh-CN')`）排序，禁止按 ID 排序。
  - 采集源列仅显示源名称（不拼插件名）；完成时间仅显示实际完成日期时间；失败日志入口紧邻「状态」列的失败图标，不再单列成功日志。
- **目标端高级参数编辑**：批量新增与表详情页均复用 `src/lib/target-options.ts`；单表详情页使用 `TargetOptionsEditor`（保留「结构化表单 / 原始 JSON」切换，不丢弃未知自定义键）。
- **测试要求**：`src/lib/` 和 `src/help/` 新增或修改纯工具逻辑时同步补充 Vitest 单测（`*.test.ts`），且测试文件参与 `tsc --noEmit` 类型校验；运行命令为 `npm test` 与 `npm run build`。
- **SSE 实时日志**：使用 `EventSource` 监听具名事件 `log` 与 `status`；终态主动 `close()`；日志文本严禁使用 `dangerouslySetInnerHTML`。
- **禁止编译期魔法**：禁止引入 auto-import、文件系统路由、SFC 自定义块或 `composite: true` 生成 `.js`/`.d.ts` 到源码目录。
- **若无必要，勿增干扰**：界面文案面向使用者而非开发者；禁止在 UI 中展示内部实现细节（如数据结构、环境变量旧名 `NODE_WEIGHTS` / `CONCURRENT_LIMIT`、技术栈名称、开发阶段标记）。
- **页面整洁与说明收纳规范（强制）**：
  - **页面只留必要标签**：主界面、卡片标题与 KPI 卡片仅保留避免误解的最短标签与数值/状态，**禁止**堆叠多行灰色小字解释、计算公式、排除规则罗列、默认参数清单或功能宣传语。
  - **长解释收纳进 `InfoHint`**：统计口径、去重规则、取整规则、阈值含义、排除范围、并发权重公式等补充说明，一律通过标题旁的 `InfoHint`（`src/components/common/info-hint.tsx`）点击弹出展示，必要时在弹窗底部附「查看帮助手册」链接跳转至 `/help?chapter=<slug>`。
  - **系统级口径入帮助手册**：跨卡片/跨页面的规则（如切日口径、当期应采定义、去重与补数口径、保留策略）统一沉淀到 `src/help/manual/` 对应章节，页面不再重复大段复述。
  - **`PageHeader` 副标题克制**：副标题能省略则省略；确需存在时不超过一行短语，禁止把阈值、字段列表或实现方式塞进副标题。
  - **例外（必须直接可见）**：会导致操作风险或误解的实时告警（如日历未覆盖、非采集日遗留失败、权限/加密缺失、不可逆危险操作提示）、表单校验错误与空状态操作引导，仍须直接展示。
  - **弹窗与卡片页脚**：`DialogDescription` 与卡片底部仅保留一句简短的交互指引或统计汇总，禁止把业务口径说明重复抄到弹窗标题下方和页脚两处。
- **静态产物不入库**：`web/static/` 已加入 `.gitignore`，仅在构建时生成。
