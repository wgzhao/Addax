package web

import "embed"

// StaticFS holds the embedded web console assets built from web/frontend into
// web/static and served by addax-server when --web-dir is not specified.
//
//go:embed all:static
var StaticFS embed.FS
