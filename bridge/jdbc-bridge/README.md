# addax-jdbc-bridge

Shared resident JVM daemon for connecting the pure-Go `addax` binary (`CGO_ENABLED=0`) to long-tail proprietary JDBC databases (DM/达梦, Kingbase/人大金仓, DB2, Sybase, OceanBase, HBase/Phoenix, SAP HANA, etc.) without spawning a JVM per job.

## Quick Start

1. Place your vendor JDBC driver JAR(s) under `./drivers/`:

```bash
mkdir -p drivers
cp /path/to/DmJdbcDriver18.jar drivers/
```

2. Start the shared daemon using the prebuilt `addax-jdbc-bridge.jar` (runs on any JRE 8+; optional because `addax` can also auto-start it on demand for local endpoints):

```bash
java -jar addax-jdbc-bridge.jar \
  --host 127.0.0.1 \
  --port 17654 \
  --drivers-dir ./drivers \
  --max-pool-size 16 \
  --max-total-conns 64 \
  --acquire-timeout-ms 30000 \
  --idle-timeout-sec 300 \
  --idle-exit-sec 0
```

> Building from source: `make build-bridge` (compiles with `javac --release 8` into `addax-jdbc-bridge.jar`).

### On-Demand Auto-Start & Connection Pooling

- **Per-datasource bounded pool & throttling**: Each `(jdbcUrl, driverClass, username)` gets a fair bounded connection pool (`--max-pool-size`, default `16`) capped by a global limit (`--max-total-conns`, default `64`). Exhausted pools return HTTP `429` after `--acquire-timeout-ms`, and the Go client automatically retries with exponential backoff.
- **On-demand auto-start**: When `bridgeEndpoint` points to localhost (`127.0.0.1` / `localhost`) and `/health` is unreachable, `addax` coordinates via a cross-process lock file to launch a single shared `AddaxJdbcBridge` daemon (with `--idle-exit-sec 600` by default). Disable with `"autoStartBridge": false` or `ADDAX_JDBC_BRIDGE_AUTOSTART=0`.
- **Health metrics**: `GET /health` reports `activeConns`, `idleConns`, `pools`, `maxPoolSize`, and `maxTotalConns`.

3. Run `addax` using `jdbcbridgereader`/`jdbcbridgewriter` or transparent aliases (`dmreader`, `kingbasereader`, `db2reader`, `sybasereader`, `oceanbasereader`, `rdbmsreader`, etc.):

```json
{
  "job": {
    "setting": { "speed": { "channel": 4 } },
    "content": {
      "reader": {
        "name": "dmreader",
        "parameter": {
          "bridgeEndpoint": "http://127.0.0.1:17654",
          "driverClass": "dm.jdbc.driver.DmDriver",
          "username": "SYSDBA",
          "password": "${enc:...}",
          "connection": {
            "jdbcUrl": ["jdbc:dm://10.0.0.10:5236"],
            "table": ["T_ORDERS"]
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
