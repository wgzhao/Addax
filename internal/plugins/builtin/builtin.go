// Package builtin registers all standard built-in Addax reader, writer,
// introspector, and descriptor plugins via package init side effects.
// Keeping registration in a shared internal package lets both cmd/addax and
// cmd/addax-server expose the exact same plugin catalog without duplication.
package builtin

import (
	// Core and stream plugins.
	_ "github.com/wgzhao/addax/internal/plugins/mysql"
	_ "github.com/wgzhao/addax/internal/plugins/postgresql"
	_ "github.com/wgzhao/addax/internal/plugins/streamreader"
	_ "github.com/wgzhao/addax/internal/plugins/streamwriter"
	_ "github.com/wgzhao/addax/internal/plugins/txtfilewriter"

	// RDBMS and JDBC bridge plugins.
	_ "github.com/wgzhao/addax/internal/plugins/greenplum"
	_ "github.com/wgzhao/addax/internal/plugins/jdbcbridge"
	_ "github.com/wgzhao/addax/internal/plugins/oracle"
	_ "github.com/wgzhao/addax/internal/plugins/sqlite"
	_ "github.com/wgzhao/addax/internal/plugins/sqlserver"

	// File and transfer plugins.
	_ "github.com/wgzhao/addax/internal/plugins/dbf"
	_ "github.com/wgzhao/addax/internal/plugins/excel"
	_ "github.com/wgzhao/addax/internal/plugins/ftp"
	_ "github.com/wgzhao/addax/internal/plugins/hdfs"
	_ "github.com/wgzhao/addax/internal/plugins/http"
	_ "github.com/wgzhao/addax/internal/plugins/jsonfile"
	_ "github.com/wgzhao/addax/internal/plugins/s3"
	_ "github.com/wgzhao/addax/internal/plugins/txtfilereader"

	// NoSQL, time-series, and messaging plugins.
	_ "github.com/wgzhao/addax/internal/plugins/cassandra"
	_ "github.com/wgzhao/addax/internal/plugins/elasticsearch"
	_ "github.com/wgzhao/addax/internal/plugins/influxdb2"
	_ "github.com/wgzhao/addax/internal/plugins/iotdb"
	_ "github.com/wgzhao/addax/internal/plugins/kafka"
	_ "github.com/wgzhao/addax/internal/plugins/mongodb"
	_ "github.com/wgzhao/addax/internal/plugins/redis"
	_ "github.com/wgzhao/addax/internal/plugins/tdengine"

	// OLAP and Hive plugins.
	_ "github.com/wgzhao/addax/internal/plugins/clickhouse"
	_ "github.com/wgzhao/addax/internal/plugins/databend"
	_ "github.com/wgzhao/addax/internal/plugins/doris"
	_ "github.com/wgzhao/addax/internal/plugins/hive"
	_ "github.com/wgzhao/addax/internal/plugins/starrocks"
)
