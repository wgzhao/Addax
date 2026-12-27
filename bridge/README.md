# Addax Bridge

`bridge/` 目录用于存放 Addax Go 引擎的可选外部桥接组件，用于在保持主二进制纯静态（`CGO_ENABLED=0`）的前提下，接入依赖厂商专有 JDBC 驱动的长尾数据源。

## 目录结构

```text
bridge/
├── README.md
└── jdbc-bridge/
    ├── addax-jdbc-bridge.jar  # 预编译零依赖共享 JDBC Bridge（仅需 JRE 8+，免编译）
    ├── AddaxJdbcBridge.java   # Bridge 源码（便于审计或自定义编译）
    ├── USAGE.md               # 中文详细使用指南（推荐先读）
    ├── README.md              # English quick start
    └── drivers/               # 放置第三方 JDBC 驱动 JAR（*.jar）
```

## 下一步

1. 将目标数据库的厂商 JDBC 驱动 JAR 复制到 `bridge/jdbc-bridge/drivers/` 目录。
2. 阅读 [jdbc-bridge/USAGE.md](jdbc-bridge/USAGE.md) 完成配置并运行 `bin/addax <job.json>`。
