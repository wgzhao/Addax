//go:build bigquery

package main

import (
	// Register optional BigQuery plugin when built with -tags bigquery.
	_ "github.com/wgzhao/addax/internal/plugins/bigquery"
)
