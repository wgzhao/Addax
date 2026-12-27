package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func runInspectCLI(rawArgs []string, stdout, stderr io.Writer) int {
	if len(rawArgs) == 0 || rawArgs[0] == "-h" || rawArgs[0] == "--help" || rawArgs[0] == "help" {
		printInspectUsage(stderr)
		if len(rawArgs) == 0 {
			return 2
		}
		return 0
	}

	action := strings.ToLower(strings.TrimSpace(rawArgs[0]))
	fs := flag.NewFlagSet("addax inspect "+action, flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		pluginName = fs.String("plugin", "", "plugin name (e.g. mysqlreader, postgresqlreader, sqlitereader, hdfsreader, mongodbreader)")
		paramJSON  = fs.String("param", "", "inline JSON parameter string")
		paramFile  = fs.String("param-file", "", "path to JSON/JSONC parameter file (use '-' for stdin)")
		schemaName = fs.String("schema", "", "schema or database name (for tables/describe)")
		tableName  = fs.String("table", "", "table, collection, or path name (for describe)")
		timeout    = fs.Duration("timeout", 30*time.Second, "timeout for metadata inspection")
		params     stringSliceFlag
		defines    stringSliceFlag
	)
	fs.Var(&params, "p", `variable definitions, e.g. -p "-Dhost=127.0.0.1" (repeatable)`)
	fs.Var(&defines, "D", "define a variable as key=value (repeatable)")

	if err := fs.Parse(rawArgs[1:]); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}

	if action == "plugin-schema" {
		return runInspectPluginSchema(*pluginName, stdout, stderr)
	}

	if strings.TrimSpace(*pluginName) == "" {
		fmt.Fprintf(stderr, "ERROR: --plugin is required for `addax inspect %s`\n", action)
		return 2
	}

	intro, ok := spi.GetIntrospector(*pluginName)
	if !ok {
		fmt.Fprintf(stderr, "ERROR: plugin %q does not support introspection (supported: %s)\n",
			*pluginName, strings.Join(spi.ListIntrospectors(), ", "))
		return 1
	}

	vars, err := mergeCLIVars(params, defines)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	rawParam, err := loadInspectParam(*paramJSON, *paramFile, vars)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch action {
	case "test-conn":
		if err := intro.TestConnection(ctx, rawParam); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		return writeInspectJSON(stdout, stderr, map[string]any{
			"plugin": strings.ToLower(strings.TrimSpace(*pluginName)),
			"ok":     true,
		})

	case "schemas":
		schemas, err := intro.ListSchemas(ctx, rawParam)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		if schemas == nil {
			schemas = []string{}
		}
		return writeInspectJSON(stdout, stderr, map[string]any{
			"plugin":  strings.ToLower(strings.TrimSpace(*pluginName)),
			"schemas": schemas,
		})

	case "tables":
		tables, err := intro.ListTables(ctx, rawParam, *schemaName)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		if tables == nil {
			tables = []spi.TableBrief{}
		}
		return writeInspectJSON(stdout, stderr, map[string]any{
			"plugin": strings.ToLower(strings.TrimSpace(*pluginName)),
			"schema": *schemaName,
			"tables": tables,
		})

	case "describe", "schema":
		if strings.TrimSpace(*tableName) == "" {
			fmt.Fprintf(stderr, "ERROR: --table is required for `addax inspect %s`\n", action)
			return 2
		}
		meta, err := intro.DescribeTable(ctx, rawParam, *schemaName, *tableName)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		return writeInspectJSON(stdout, stderr, meta)

	default:
		fmt.Fprintf(stderr, "ERROR: unknown inspect subcommand %q\n", action)
		printInspectUsage(stderr)
		return 2
	}
}

func runInspectPluginSchema(pluginName string, stdout, stderr io.Writer) int {
	name := strings.TrimSpace(pluginName)
	if name == "" {
		return writeInspectJSON(stdout, stderr, spi.ListDescriptors())
	}
	desc, ok := spi.GetDescriptor(name)
	if !ok {
		fmt.Fprintf(stderr, "ERROR: unknown plugin %q\n", name)
		return 1
	}
	return writeInspectJSON(stdout, stderr, desc)
}

func loadInspectParam(inline, filePath string, vars map[string]string) (json.RawMessage, error) {
	var raw string
	switch {
	case strings.TrimSpace(inline) != "":
		raw = inline
	case strings.TrimSpace(filePath) == "-":
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("read param from stdin: %w", err)
		}
		raw = string(b)
	case strings.TrimSpace(filePath) != "":
		b, err := os.ReadFile(filePath)
		if err != nil {
			return nil, fmt.Errorf("read param file %q: %w", filePath, err)
		}
		raw = string(b)
	default:
		return json.RawMessage(`{}`), nil
	}

	expanded := config.ExpandVariables(raw, vars)
	resolved, err := config.ResolveEncrypted(expanded)
	if err != nil {
		return nil, fmt.Errorf("decrypt parameter secrets: %w", err)
	}
	cleaned := config.StripJSONC([]byte(resolved))
	if !json.Valid(cleaned) {
		return nil, fmt.Errorf("parameter is not valid JSON")
	}
	return json.RawMessage(cleaned), nil
}

func writeInspectJSON(stdout, stderr io.Writer, v any) int {
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		fmt.Fprintf(stderr, "ERROR: encode JSON output: %v\n", err)
		return 1
	}
	return 0
}

func printInspectUsage(w io.Writer) {
	fmt.Fprintf(w, `Usage: addax inspect <subcommand> [flags]

Subcommands:
  test-conn      Test connectivity to a data source
  schemas        List schemas / databases / top-level directories
  tables         List tables / collections / files in a schema
  describe       Describe columns and primary keys of a table (alias: schema)
  plugin-schema  Output self-describing plugin metadata and parameter schemas

Common Flags:
  --plugin <name>       Plugin name (e.g. mysqlreader, postgresqlreader, sqlitereader)
  --param <json>        Inline JSON connection parameter
  --param-file <path>   Path to JSON/JSONC parameter file ('-' for stdin)
  --schema <name>       Schema / database / directory path
  --table <name>        Table / collection / file name
  --timeout <duration>  Operation timeout (default 30s)
  -D key=value          Define variable for ${key} expansion (repeatable)
`)
}
