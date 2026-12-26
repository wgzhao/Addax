package main

// Register built-in OLAP and Hive plugins.
import (
	_ "github.com/wgzhao/addax/internal/plugins/clickhouse"
	_ "github.com/wgzhao/addax/internal/plugins/databend"
	_ "github.com/wgzhao/addax/internal/plugins/doris"
	_ "github.com/wgzhao/addax/internal/plugins/hive"
	_ "github.com/wgzhao/addax/internal/plugins/starrocks"
)
