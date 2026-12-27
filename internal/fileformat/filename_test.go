package fileformat

import (
	"regexp"
	"testing"
	"time"
)

func TestSplitFileNamerFormatAndMemoization(t *testing.T) {
	fixed := time.Date(2026, 12, 26, 2, 0, 11, 223_000_000, time.UTC)
	n := &SplitFileNamer{
		names: make(map[string]string),
		now:   func() time.Time { return fixed },
	}

	got1 := n.Name("split-0000", "addax", ".orc", "")
	pat := regexp.MustCompile(`^addax_20261226_020011_223_[0-9a-z]{8}\.orc$`)
	if !pat.MatchString(got1) {
		t.Fatalf("unexpected filename %q", got1)
	}

	// Same splitID must return the exact same memoized name.
	if got2 := n.Name("split-0000", "addax", ".orc", ""); got2 != got1 {
		t.Fatalf("expected memoized name %q, got %q", got1, got2)
	}

	// Different splitID must generate a distinct name.
	gotOther := n.Name("split-0001", "addax", ".orc", "")
	if gotOther == got1 {
		t.Fatalf("expected distinct name for split-0001, got duplicate %q", gotOther)
	}
}

func TestSplitFileNamerWithExtensionAndDir(t *testing.T) {
	fixed := time.Date(2026, 12, 26, 2, 0, 11, 5_000_000, time.UTC)
	n := &SplitFileNamer{
		names: make(map[string]string),
		now:   func() time.Time { return fixed },
	}

	cases := []struct {
		splitID     string
		fileName    string
		defaultExt  string
		compressExt string
		pattern     string
	}{
		{"s0", "out.csv", ".txt", ".gz", `^out_20261226_020011_005_[0-9a-z]{8}\.csv\.gz$`},
		{"s1", "exports/orders.csv", ".txt", "", `^exports/orders_20261226_020011_005_[0-9a-z]{8}\.csv$`},
		{"s2", "exports/orders", "parquet", "", `^exports/orders_20261226_020011_005_[0-9a-z]{8}\.parquet$`},
		{"s3", "data.gz", ".txt", ".gz", `^data_20261226_020011_005_[0-9a-z]{8}\.gz$`},
	}
	for _, tc := range cases {
		got := n.Name(tc.splitID, tc.fileName, tc.defaultExt, tc.compressExt)
		if !regexp.MustCompile(tc.pattern).MatchString(got) {
			t.Errorf("case %s: got %q, want match %s", tc.splitID, got, tc.pattern)
		}
	}
}

func TestMatchesOutputPrefix(t *testing.T) {
	if !MatchesOutputPrefix("addax_20261226_020011_223_e51nbdh4.orc", "addax") {
		t.Error("expected match for plain prefix")
	}
	if !MatchesOutputPrefix("out_20261226_020011_223_e51nbdh4.orc", "out.orc") {
		t.Error("expected match for extension-bearing fileName")
	}
	if !MatchesOutputPrefix("out.orc", "out.orc") {
		t.Error("expected match for exact fileName")
	}
	if MatchesOutputPrefix("out2_20261226_020011_223_e51nbdh4.orc", "out.orc") {
		t.Error("unexpected match for unrelated file")
	}
}
