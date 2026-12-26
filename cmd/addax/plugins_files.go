package main

import (
	// Register file and transfer plugins.
	_ "github.com/wgzhao/addax/internal/plugins/dbf"
	_ "github.com/wgzhao/addax/internal/plugins/excel"
	_ "github.com/wgzhao/addax/internal/plugins/ftp"
	_ "github.com/wgzhao/addax/internal/plugins/hdfs"
	_ "github.com/wgzhao/addax/internal/plugins/http"
	_ "github.com/wgzhao/addax/internal/plugins/jsonfile"
	_ "github.com/wgzhao/addax/internal/plugins/s3"
	_ "github.com/wgzhao/addax/internal/plugins/txtfilereader"
)
