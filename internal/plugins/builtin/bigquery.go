//go:build bigquery

package builtin

import (
	// Register optional BigQuery plugin when built with -tags bigquery.
	_ "github.com/wgzhao/addax/internal/plugins/bigquery"
)
