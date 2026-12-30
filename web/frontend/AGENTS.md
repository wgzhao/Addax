# Addax Server Frontend (`web/frontend`)

## 1. 技术栈锁定

| 层 | 选型 | 版本约束 | 说明 |
| --- | --- | --- | --- |
| 运行时 | React | `^19` | 纯函数组件 + Hooks |
| 语言 | TypeScript | `^5.9` | `strict: true`，唯一静态真相是 `tsc --noEmit` |
| 构建 | Vite | `^7` | 输出 `../static`（`emptyOutDir: true`），供 `web/embed.go` (`-tags embed_web`) 嵌入 |
| 路由 | React Router | `^7` | 显式 `createBrowserRouter`（禁止自动路由插件） |
| 样式 | Tailwind CSS | `^4` (`@tailwindcss/vite`) | 纯 CSS `@theme` 变量驱动，无 `tailwind.config.js` / `postcss.config.js` |
| UI 组件 | shadcn/ui 模式（Radix UI） | 源码位于 `src/components/ui/` | 组件源码在仓库内维护，禁止再引入 Vuetify / Ant Design 等黑盒组件库 |
| 图标 | `lucide-react` | 按需 SVG | 禁止引入 `@mdi/font` 等字体图标包 |
| 数据请求 | `@tanstack/react-query` | `^5` | 配合 `src/lib/api.ts`（原生 `fetch`，无 Axios） |
| 表格 | `@tanstack/react-table` | `^8` | 通过 `src/components/common/data-table.tsx` 统一封装 |
| Toast | `sonner` | `^2` | 统一通过 `toast.success/error/info/warning` 提示 |

## 2. 视觉与主题 Token 原则

- **先默认，后定制**：字体直接使用 Tailwind / 浏览器默认栈；暂不复制 `addax-admin` 的 CJK 覆盖 CSS 或 SCSS。仅当实际视觉体验不足时再针对性调整。
- **复用交互而非样式**：从 `../addax-admin/frontend` 只复用经过生产验证的**交互逻辑与业务规则**（如 URL 自动推断插件、Doris vs MySQL 区分、EXTERNAL 禁 DDL、脱敏密钥回填、测试通过后才允许启用告警通道），不绑定其 Vuetify 视觉样式。
- **唯一语义色 Token**：所有颜色、圆角、边框、阴影只在 `src/index.css` 的 `:root` 与 `.dark` 中定义（OKLCH 语义色：`background` / `foreground` / `card` / `popover` / `primary` / `secondary` / `muted` / `accent` / `destructive` / `border` / `input` / `ring` / `success` / `warning` / `info`）。
- **禁止硬编码色值**（日志终端等深色独立区域除外）：组件一律使用 Tailwind 语义类（如 `bg-card`、`text-muted-foreground`、`border-border`、`bg-primary`），确保亮暗色和 Radix Portal 天然一致。
- **暗色模式**：由 `<html>` 上的 `.dark` class 驱动（`@custom-variant dark (&:where(.dark, .dark *));`）。

## 3. 目录与代码约定

```text
src/
  components/ui/       # shadcn/ui 基础原子组件（Button/Card/Dialog/Input/Select/Table/Tabs...）
  components/common/   # 业务通用组件（PageHeader/DataTable/StatusBadge/ConfirmDialog/DataSourceDialog）
  hooks/               # AuthProvider / ThemeProvider 等上下文与 hooks
  layouts/             # AppLayout（顶栏/抽屉/页脚）、AuthLayout
  lib/                 # utils.ts (cn)、api.ts (fetch client)、format.ts、plugin-detect.ts
  pages/               # 显式路由页面组件
  services/            # 按领域对接 /api/v1/*
  types/               # TypeScript 模型定义（ID 一律为 string，时间戳为 Unix 毫秒 number）
  router.tsx           # 显式路由表与权限守卫
  index.css            # Tailwind + 语义色 Token
```

## 4. 关键契约与禁止项

- **API 前缀与错误格式**：统一 `/api/v1/*`；错误响应读取 `{ error: string }`。
- **双模式认证**：启动时调用 `GET /api/v1/auth/me` 探测 `authEnabled`：
  - `authEnabled === false`：免登录直进控制台，默认具备管理员能力；`/login` 与 `/account` 重定向回 `/`。
  - `authEnabled === true`：完整 JWT + RBAC + 源级 `OPERATE` 权限；网络/5xx 探测失败必须 fail-closed，不得静默放行。
- **SSE 实时日志**：使用 `EventSource` 监听具名事件 `log` 与 `status`；终态主动 `close()`；日志文本严禁使用 `dangerouslySetInnerHTML`。
- **禁止编译期魔法**：禁止引入 auto-import、文件系统路由、SFC 自定义块或 `composite: true` 生成 `.js`/`.d.ts` 到源码目录。
- **若无必要，勿增干扰**：界面文案面向使用者而非开发者；禁止在 UI 中展示内部实现细节（如数据结构、自动组装规则、技术栈名称、开发阶段标记）。仅保留对操作决策有直接帮助的提示（错误、告警、必填、格式约束）。
- **静态产物不入库**：`web/static/` 已加入 `.gitignore`，仅在构建时生成。
