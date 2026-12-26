package main

import (
	// Register built-in RDBMS plugins.
	_ "github.com/wgzhao/addax/internal/plugins/greenplum"
	_ "github.com/wgzhao/addax/internal/plugins/jdbcbridge"
	_ "github.com/wgzhao/addax/internal/plugins/oracle"
	_ "github.com/wgzhao/addax/internal/plugins/sqlite"
	_ "github.com/wgzhao/addax/internal/plugins/sqlserver"
)
