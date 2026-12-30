//go:build embed_web

package web

import (
	"embed"
	"io/fs"
)

//go:embed all:static
var staticFS embed.FS

// StaticFS holds the embedded web console assets built from web/frontend into
// web/static and served by addax-server when --web-dir is not specified.
var StaticFS fs.FS = staticFS
