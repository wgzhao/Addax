# addax-jdbc-bridge

Shared resident JVM daemon for connecting the pure-Go `addax` binary (`CGO_ENABLED=0`) to long-tail proprietary JDBC databases (DM/达梦, Kingbase/人大金仓, DB2, Sybase, OceanBase, HBase/Phoenix, SAP HANA, etc.) without spawning a JVM per job.

## Quick Start

1. Place your vendor JDBC driver JAR(s) under `./drivers/`:

```bash
mkdir -p drivers
cp /path/to/DmJdbcDriver18.jar drivers/
```

2. Compile and start the shared daemon (requires JDK 21+):

```bash
javac AddaxJdbcBridge.java
java AddaxJdbcBridge --host 127.0.0.1 --port 17654 --drivers-dir ./drivers
```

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
