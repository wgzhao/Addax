# 账号、权限与安全

启用 `--auth`（或 `ADDAX_AUTH_ENABLED=true`）后，`addax-server` 会开启 JWT 认证、RBAC 权限校验与审计日志记录。

## 角色模型

| 角色 | 说明 | 权限范围 |
| ---- | ---- | -------- |
| `admin` | 系统管理员 | 全局读写、账号与授权管理、审计日志、系统配置与交易日历同步、类型映射与清理策略维护 |
| `user` | 普通操作员 | 仅可访问和操作**已授权采集源**下的采集表、执行记录、补数、日志及执行快照 |
| `guest` | 只读访客 | 仅允许只读浏览，禁止写操作、触发执行与查看敏感快照 |

> 系统内置「最后一位启用管理员保护」：无法禁用或降级最后一个启用的 `admin` 账号。

## 首次登录强制改密

- 启用 `--auth` 且用户表为空时，系统会初始化管理员账号（默认 `admin` / `admin123`）。
- 匹配默认密码（`admin`/`admin123` 或 `user`/`user123`）或被管理员勾选「下次登录强制改密」的账号，登录后会进入 `/force-change-password` 页面。
- 在完成改密前，调用业务接口会返回 `403 PASSWORD_CHANGE_REQUIRED`（前端自动引导跳转改密页）。
- 管理员重置密码时，若重置为默认密码，系统会强制开启 `mustChangePassword=true`。

## 登出与 Token 吊销

- 控制台注销会调用 `POST /api/v1/auth/logout`，后端基于 JWT `jti` 持久化吊销记录（`revoked_tokens`），并结合用户级 `auth_version`（改密、停用或权限变更时递增）使旧 Token 立即失效。
- 敏感操作（改密、账号变更、权限调整、手动触发等）均写入「系统管理 → [审计日志](/audit)」。

## 执行快照与凭据安全

- 写入 `executions.jobSnapshot` 的任务 JSON 会自动脱敏密码与密钥字段；查看快照详情受权限控制。
- 告警通道密钥通过 `--secret-key`（或 `ADDAX_SECRET_KEY`，AES-256-GCM）加密存储，支持 `--previous-secret-key` 平滑轮换。
- 生产环境建议同时配置：
  - `--jwt-secret` / `ADDAX_JWT_SECRET`
  - `--worker-token` / `ADDAX_WORKER_TOKEN`（保护 Worker WebSocket 注册）
  - `--secret-key` / `ADDAX_SECRET_KEY`
