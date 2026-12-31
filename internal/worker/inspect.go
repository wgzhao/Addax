package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
	"github.com/wgzhao/addax/internal/workerproto"
)

// RunInspect executes a control-plane metadata inspection request in-process
// using the registered SPI Introspector / Descriptor catalog.
func RunInspect(ctx context.Context, req workerproto.InspectRequestPayload) workerproto.InspectResultPayload {
	res := workerproto.InspectResultPayload{
		RequestID: req.RequestID,
	}

	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "plugin-schema" {
		name := strings.TrimSpace(req.Plugin)
		var out any
		if name == "" {
			out = spi.ListDescriptors()
		} else {
			desc, ok := spi.GetDescriptor(name)
			if !ok {
				res.Error = fmt.Sprintf("unknown plugin %q", name)
				return res
			}
			out = desc
		}
		b, err := json.Marshal(out)
		if err != nil {
			res.Error = fmt.Sprintf("encode plugin schema: %v", err)
			return res
		}
		res.OK = true
		res.Data = b
		return res
	}

	pluginName := strings.ToLower(strings.TrimSpace(req.Plugin))
	if pluginName == "" {
		res.Error = "plugin is required"
		return res
	}
	intro, ok := spi.GetIntrospector(pluginName)
	if !ok {
		res.Error = fmt.Sprintf("plugin %q does not support introspection", pluginName)
		return res
	}

	rawParam, err := resolveInspectParam(req.Param)
	if err != nil {
		res.Error = err.Error()
		return res
	}

	timeout := 30 * time.Second
	if req.TimeoutSec > 0 {
		timeout = time.Duration(req.TimeoutSec) * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var payload any
	switch action {
	case "test-conn":
		if err := intro.TestConnection(runCtx, rawParam); err != nil {
			res.Error = err.Error()
			return res
		}
		payload = map[string]any{"plugin": pluginName, "ok": true}

	case "schemas":
		schemas, err := intro.ListSchemas(runCtx, rawParam)
		if err != nil {
			res.Error = err.Error()
			return res
		}
		if schemas == nil {
			schemas = []string{}
		}
		payload = map[string]any{"plugin": pluginName, "schemas": schemas}

	case "tables":
		tables, err := intro.ListTables(runCtx, rawParam, req.Schema)
		if err != nil {
			res.Error = err.Error()
			return res
		}
		if tables == nil {
			tables = []spi.TableBrief{}
		}
		payload = map[string]any{"plugin": pluginName, "schema": req.Schema, "tables": tables}

	case "describe", "schema":
		if strings.TrimSpace(req.Table) == "" {
			res.Error = "table is required for describe"
			return res
		}
		meta, err := intro.DescribeTable(runCtx, rawParam, req.Schema, req.Table)
		if err != nil {
			res.Error = err.Error()
			return res
		}
		payload = meta

	case "exec-ddl":
		if len(req.Statements) == 0 {
			res.Error = "statements is required for exec-ddl"
			return res
		}
		exec, ok := intro.(spi.DDLExecutor)
		if !ok {
			res.Error = fmt.Sprintf("plugin %q does not support managed DDL execution", pluginName)
			return res
		}
		if err := exec.ExecuteDDL(runCtx, rawParam, req.Statements); err != nil {
			res.Error = err.Error()
			return res
		}
		payload = map[string]any{"plugin": pluginName, "executed": len(req.Statements)}

	case "max-value":
		if strings.TrimSpace(req.Table) == "" || strings.TrimSpace(req.Column) == "" {
			res.Error = "table and column are required for max-value"
			return res
		}
		reader, ok := intro.(spi.MaxValueReader)
		if !ok {
			res.Error = fmt.Sprintf("plugin %q does not support max-value lookup", pluginName)
			return res
		}
		val, err := reader.GetMaxValue(runCtx, rawParam, spi.MaxValueRequest{
			Schema:          req.Schema,
			Table:           req.Table,
			Column:          req.Column,
			PartitionFilter: req.Filter,
		})
		if err != nil {
			res.Error = err.Error()
			return res
		}
		payload = map[string]any{
			"plugin": pluginName,
			"table":  req.Table,
			"column": req.Column,
			"value":  val,
		}

	default:
		res.Error = fmt.Sprintf("unsupported inspect action %q", req.Action)
		return res
	}

	b, err := json.Marshal(payload)
	if err != nil {
		res.Error = fmt.Sprintf("encode inspect result: %v", err)
		return res
	}
	res.OK = true
	res.Data = b
	return res
}

func resolveInspectParam(raw json.RawMessage) (json.RawMessage, error) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return json.RawMessage(`{}`), nil
	}
	resolved, err := config.ResolveEncrypted(string(raw))
	if err != nil {
		return nil, fmt.Errorf("decrypt parameter secrets: %w", err)
	}
	cleaned := config.StripJSONC([]byte(resolved))
	if !json.Valid(cleaned) {
		return nil, fmt.Errorf("inspect parameter is not valid JSON")
	}
	return json.RawMessage(cleaned), nil
}
