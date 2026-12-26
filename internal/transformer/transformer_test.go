package transformer

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
)

func TestTransformerChainBuiltins(t *testing.T) {
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "code", Type: columnar.TypeString},
		},
	}
	pool := columnar.NewBoundedPool(schema, 4, 8)
	ctx := context.Background()

	specs := []config.TransformerSpec{
		{Name: "dx_filter", Parameter: json.RawMessage(`{"columnIndex":0,"paras":["<=","1"]}`)},
		{Name: "dx_trim", Parameter: json.RawMessage(`{"columnIndex":1}`)},
		{Name: "dx_substr", Parameter: json.RawMessage(`{"columnIndex":1,"paras":["0","4"]}`)},
		{Name: "dx_replace", Parameter: json.RawMessage(`{"columnIndex":1,"paras":["1","2","**"]}`)},
		{Name: "dx_pad", Parameter: json.RawMessage(`{"columnIndex":2,"paras":["l","5","0"]}`)},
	}
	chain, err := NewChain(specs)
	if err != nil {
		t.Fatalf("NewChain: %v", err)
	}

	in, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Row 0: id=1 -> dropped by dx_filter (<= 1).
	in.Columns[0].AppendInt64(1)
	in.Columns[1].AppendString("  dropme  ")
	in.Columns[2].AppendString("9")
	// Row 1: id=2, name="  北京欢迎你  " -> trim -> substr(0,4)="北京欢迎" -> replace(1,2,"**")="北**迎", code="42" -> "00042".
	in.Columns[0].AppendInt64(2)
	in.Columns[1].AppendString("  北京欢迎你  ")
	in.Columns[2].AppendString("42")
	// Row 2: id=3, NULL name & code preserved.
	in.Columns[0].AppendInt64(3)
	in.Columns[1].AppendNull()
	in.Columns[2].AppendNull()
	in.NumRows = 3
	in.RecomputeBytes()

	out, err := chain.Apply(ctx, in, pool)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	defer pool.Release(out)

	if out.NumRows != 2 {
		t.Fatalf("NumRows = %d, want 2", out.NumRows)
	}
	if out.Columns[0].Int64s[0] != 2 || string(out.Columns[1].BytesAt(0)) != "北**迎" || string(out.Columns[2].BytesAt(0)) != "00042" {
		t.Fatalf("row 0 mismatch: id=%d name=%q code=%q", out.Columns[0].Int64s[0], out.Columns[1].BytesAt(0), out.Columns[2].BytesAt(0))
	}
	if out.Columns[0].Int64s[1] != 3 || !out.Columns[1].IsNull(1) || !out.Columns[2].IsNull(1) {
		t.Fatalf("row 1 NULL preservation mismatch")
	}
}

func TestTransformerLikeAndHashAndCase(t *testing.T) {
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "tag", Type: columnar.TypeString},
			{Name: "secret", Type: columnar.TypeString},
		},
	}
	pool := columnar.NewBoundedPool(schema, 4, 8)
	ctx := context.Background()

	specs := []config.TransformerSpec{
		{Name: "dx_filter", Parameter: json.RawMessage(`{"columnIndex":0,"paras":["like","tmp_%"]}`)},
		{Name: "dx_upper", Parameter: json.RawMessage(`{"columnIndex":0}`)},
		{Name: "dx_md5", Parameter: json.RawMessage(`{"columnIndex":1}`)},
	}
	chain, err := NewChain(specs)
	if err != nil {
		t.Fatalf("NewChain: %v", err)
	}

	in, _ := pool.Acquire(ctx)
	in.Columns[0].AppendString("tmp_123")
	in.Columns[1].AppendString("x")
	in.Columns[0].AppendString("prod_ok")
	in.Columns[1].AppendString("hello")
	in.NumRows = 2

	out, err := chain.Apply(ctx, in, pool)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	defer pool.Release(out)

	if out.NumRows != 1 {
		t.Fatalf("NumRows = %d, want 1", out.NumRows)
	}
	if string(out.Columns[0].BytesAt(0)) != "PROD_OK" {
		t.Fatalf("tag = %q, want PROD_OK", out.Columns[0].BytesAt(0))
	}
	if string(out.Columns[1].BytesAt(0)) != "5d41402abc4b2a76b9719d911017c592" {
		t.Fatalf("md5 = %q", out.Columns[1].BytesAt(0))
	}
}
