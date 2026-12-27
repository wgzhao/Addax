# Addax JDBC Bridge 使用指南

`addax-jdbc-bridge` 是 Addax Go 引擎的**共享常驻 JDBC 桥接进程**，用于接入依赖专有 JDBC 驱动的长尾数据库（如达梦 DM、人大金仓 Kingbase、DB2、Sybase ASE、OceanBase、SAP HANA 等）。

- **零外部依赖、免编译**：发行包已自带预编译的 `addax-jdbc-bridge.jar`（Java 8 字节码），目标机器只需 **JRE 8+**，无需安装 JDK 或现场编译。
- **单 JVM 多任务共享**：数十个并发 `addax` 进程共享同一个常驻 JVM，内置按数据源隔离的有界连接池与 429 自动重试背压，避免每任务拉起一个 JVM。
- **按需自动拉起**：默认情况下，无需手动启动 Bridge 进程；`addax` 首次执行桥接任务时会自动拉起并在空闲后自动退出。

---

## 1. 支持的插件名称

以下插件均内置在 `bin/addax` 中，可直接作为 Job 的 `reader.name` / `writer.name` 使用：

| 数据源 | Reader 名称 | Writer 名称 |
| --- | --- | --- |
| 通用 JDBC Bridge | `jdbcbridgereader` | `jdbcbridgewriter` |
| 通用 RDBMS | `rdbmsreader` | `rdbmswriter` |
| 达梦 (DM) | `dmreader` | `dmwriter` |
| 人大金仓 (Kingbase) | `kingbasereader` | `kingbasewriter` |
| IBM DB2 | `db2reader` | `db2writer` |
| Sybase ASE | `sybasereader` | `sybasewriter` |
| OceanBase | `oceanbasereader` | `oceanbasewriter` |
| SAP HANA | `hanareader` | `hanawriter` |

---

## 2. 前置条件

1. 目标运行机器已安装 **JRE 8 或更高版本**（验证命令：`java -version`，无需 JDK / `javac`）。
   - 若多台采集机中不希望每台都装 Java，也可只在 1 台有 JRE 的机器上启动常驻 Bridge，其余节点配置 `bridgeEndpoint` 远程访问。
2. 准备好对应数据库的厂商 JDBC 驱动 JAR 文件（如 `jconn4-16.0.jar`、`DmJdbcDriver18.jar`、`kingbase8-*.jar`、`jcc-*.jar` 等）。

---

## 3. 快速上手（2 步）

假设 Addax 安装目录为 `<ADDAX_HOME>`（即包含 `bin/`、`bridge/`、`conf/` 的目录）。

### 步骤 1：放入厂商 JDBC 驱动 JAR

将驱动 JAR 复制到 `<ADDAX_HOME>/bridge/jdbc-bridge/drivers/` 目录：

```bash
cp /path/to/jconn4-16.0.jar <ADDAX_HOME>/bridge/jdbc-bridge/drivers/
```

可同时放入多个不同数据库的驱动 JAR，Bridge 启动时会自动扫描该目录下全部 `*.jar`。

### 步骤 2：编写 Job 并执行

直接运行 `bin/addax <job.json>` 即可，默认会自动加载 `<ADDAX_HOME>/bridge/jdbc-bridge/addax-jdbc-bridge.jar` 并拉起本机 `http://127.0.0.1:17654` 的共享 Bridge 进程：

```bash
<ADDAX_HOME>/bin/addax job.json
```

> 若从源码仓库自行构建且未生成 `addax-jdbc-bridge.jar`，可执行 `make build-bridge` 预编译，或直接保留 `AddaxJdbcBridge.java`（源码模式需 JDK 11+）。

---

## 4. 运行模式

### 模式 A：按需自动拉起（默认）

当 `bridgeEndpoint` 未配置或指向本机地址（`127.0.0.1` / `localhost` / `::1`）且 `/health` 不可达时，`addax` 会：

1. 通过跨进程锁文件（`/tmp/addax-jdbc-bridge-<port>.lock`）协调，保证同一端口只启动一个共享 JVM。
2. 按顺序查找 `<ADDAX_HOME>/bridge/jdbc-bridge/` 下的 `addax-jdbc-bridge.jar` → `AddaxJdbcBridge.class` → `AddaxJdbcBridge.java`。
3. 后台启动守护进程（默认空闲 600 秒自动退出），日志输出到 `/tmp/addax-jdbc-bridge-<port>.log`。

### 模式 B：手动常驻启动（推荐用于集中部署或自定义池参数）

如果希望将 Bridge 作为独立服务常驻运行，或部署在单独机器供多个节点访问：

```bash
cd <ADDAX_HOME>/bridge/jdbc-bridge

nohup java -jar addax-jdbc-bridge.jar \
  --host 127.0.0.1 \
  --port 17654 \
  --drivers-dir ./drivers \
  --max-pool-size 16 \
  --max-total-conns 64 \
  --acquire-timeout-ms 30000 \
  --idle-timeout-sec 300 \
  --idle-exit-sec 0 \
  >/tmp/addax-jdbc-bridge.log 2>&1 </dev/null &
```

验证服务健康状态与连接池指标：

```bash
curl http://127.0.0.1:17654/health
# 示例输出：
# {"status":"ok","activeConns":0,"idleConns":1,"pools":1,"maxPoolSize":16,"maxTotalConns":64}
```

#### CLI 启动参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--host` | `127.0.0.1` | 监听地址（如需跨机访问可设为 `0.0.0.0`） |
| `--port` | `17654` | 监听端口 |
| `--drivers-dir` | `./drivers` | JDBC 驱动 JAR 目录 |
| `--max-pool-size` | `16` | 单个数据源 `(jdbcUrl, driverClass, username)` 最大连接数 |
| `--max-total-conns` | `64` | 整个 Bridge 进程全局最大连接数 |
| `--acquire-timeout-ms` | `30000` | 获取连接超时时间（毫秒），超时返回 HTTP 429 并由 Addax 自动退避重试 |
| `--idle-timeout-sec` | `300` | 空闲连接回收时间（秒） |
| `--idle-exit-sec` | `0` | 无请求空闲自动退出时间（秒），`0` 表示常驻不退出 |

---

## 5. Job 参数与环境变量

### Job `parameter` 专有字段

| 字段 | 必填 | 默认值 | 说明 |
| --- | :---: | --- | --- |
| `bridgeEndpoint` | 否 | `http://127.0.0.1:17654` | Bridge 服务地址，支持 `http://host:port` 或 `unix:///path/to.sock` |
| `driverClass` | 否 | 空（SPI 自动发现） | 显式指定 JDBC Driver 类名（老驱动无 `META-INF/services/java.sql.Driver` 时必填） |
| `autoStartBridge` | 否 | `true` | 是否允许自动拉起本机 Bridge |
| `bridgeDriversDir` | 否 | `<bridgeDir>/drivers` | 自动拉起时传递给 `--drivers-dir` 的路径 |

### 环境变量

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `ADDAX_JDBC_BRIDGE` | `http://127.0.0.1:17654` | 默认 `bridgeEndpoint`（Job 中显式配置优先） |
| `ADDAX_JDBC_BRIDGE_AUTOSTART` | `1` | 设为 `0`/`false`/`no`/`off` 可全局禁用自动拉起 |
| `ADDAX_JDBC_BRIDGE_DIR` | 自动探测 | 指定包含 `AddaxJdbcBridge.class`/`.java`/`.jar` 的目录 |
| `ADDAX_JDBC_BRIDGE_JAR` | 无 | 直接指定可执行 JAR 路径 |
| `ADDAX_JDBC_DRIVERS_DIR` | `<bridgeDir>/drivers` | 指定默认驱动 JAR 目录 |
| `ADDAX_JAVA_BIN` | `java` | 指定自动拉起使用的 `java` 可执行文件路径 |
| `ADDAX_JDBC_BRIDGE_MAX_POOL_SIZE` | `16` | 自动拉起时的 `--max-pool-size` |
| `ADDAX_JDBC_BRIDGE_MAX_TOTAL_CONNS` | `64` | 自动拉起时的 `--max-total-conns` |
| `ADDAX_JDBC_BRIDGE_IDLE_EXIT_SEC` | `600` | 自动拉起时的 `--idle-exit-sec` |

---

## 6. 配置示例

### 示例 1：Sybase ASE 读取并打印到终端

```json
{
  "job": {
    "setting": { "speed": { "channel": 1 } },
    "content": {
      "reader": {
        "name": "sybasereader",
        "parameter": {
          "driverClass": "com.sybase.jdbc4.jdbc.SybDriver",
          "username": "sa",
          "password": "password",
          "column": ["id", "name", "score"],
          "where": "id > 0",
          "connection": {
            "jdbcUrl": ["jdbc:sybase:Tds:10.0.0.10:5000/testdb"],
            "table": ["orders"]
          }
        }
      },
      "writer": {
        "name": "streamwriter",
        "parameter": { "print": true }
      }
    }
  }
}
```

### 示例 2：写入 Sybase ASE（带 `preSql`）

```json
{
  "job": {
    "setting": { "speed": { "channel": 2 } },
    "content": {
      "reader": {
        "name": "streamreader",
        "parameter": {
          "sliceRecordCount": 100,
          "column": [
            { "type": "long", "value": "1001" },
            { "type": "string", "value": "hello" }
          ]
        }
      },
      "writer": {
        "name": "sybasewriter",
        "parameter": {
          "driverClass": "com.sybase.jdbc4.jdbc.SybDriver",
          "username": "sa",
          "password": "password",
          "column": ["id", "name"],
          "preSql": ["DELETE FROM @table"],
          "connection": {
            "jdbcUrl": "jdbc:sybase:Tds:10.0.0.10:5000/testdb",
            "table": ["orders"]
          }
        }
      }
    }
  }
}
```

### 示例 3：达梦 (DM) 使用 `querySql` 读取

```json
{
  "job": {
    "setting": { "speed": { "channel": 1 } },
    "content": {
      "reader": {
        "name": "dmreader",
        "parameter": {
          "driverClass": "dm.jdbc.driver.DmDriver",
          "username": "SYSDBA",
          "password": "${enc:...}",
          "connection": {
            "jdbcUrl": ["jdbc:dm://10.0.0.20:5236"],
            "querySql": ["SELECT ID, NAME FROM T_ORDERS WHERE STATUS = 1"]
          }
        }
      },
      "writer": {
        "name": "streamwriter",
        "parameter": { "print": true }
      }
    }
  }
}
```

---

## 7. 常见问题排查

1. **`java runtime "java" not found in PATH`**
   安装 JRE 8+，或设置 `export ADDAX_JAVA_BIN=/path/to/jre/bin/java`。
2. **`UnsupportedClassVersionError`**
   官方发行包中的 `addax-jdbc-bridge.jar` 已按 Java 8 字节码编译；若自行编译请使用 `javac --release 8 AddaxJdbcBridge.java`（或运行 `make build-bridge`）。
3. **`No suitable driver found` 或 `ClassNotFoundException`**
   - 确认厂商驱动 JAR 已放入 `<ADDAX_HOME>/bridge/jdbc-bridge/drivers/`（且扩展名为 `.jar`）。
   - 如果是在 Bridge 已启动后才放入新 JAR，需重启 `AddaxJdbcBridge` 进程使其重新扫描加载。
4. **查看自动拉起的 Bridge 日志**
   检查 `/tmp/addax-jdbc-bridge-17654.log`（端口号随 `bridgeEndpoint` 变化）。
5. **返回 HTTP 429**
   并发连接数超过 `--max-pool-size` 或 `--max-total-conns`，可调大对应参数或环境变量。
