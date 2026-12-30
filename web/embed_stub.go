//go:build !embed_web

package web

import "io/fs"

// StaticFS is nil when built without -tags embed_web. Pass --web-dir at runtime
// or rebuild with `make build-server` (which builds web/static and passes -tags embed_web).
var StaticFS fs.FS
