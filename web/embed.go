package web

import "embed"

// StaticFS holds the embedded M1 MVP web console assets served by addax-server
// when --web-dir is not specified.
//
//go:embed static/*
var StaticFS embed.FS
