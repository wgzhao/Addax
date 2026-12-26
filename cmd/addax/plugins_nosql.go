package main

import (
	// Register NoSQL, time-series, MQ, and cloud data warehouse plugins.
	_ "github.com/wgzhao/addax/internal/plugins/bigquery"
	_ "github.com/wgzhao/addax/internal/plugins/cassandra"
	_ "github.com/wgzhao/addax/internal/plugins/elasticsearch"
	_ "github.com/wgzhao/addax/internal/plugins/influxdb2"
	_ "github.com/wgzhao/addax/internal/plugins/iotdb"
	_ "github.com/wgzhao/addax/internal/plugins/kafka"
	_ "github.com/wgzhao/addax/internal/plugins/mongodb"
	_ "github.com/wgzhao/addax/internal/plugins/redis"
	_ "github.com/wgzhao/addax/internal/plugins/tdengine"
)
