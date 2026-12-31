package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestCollectionWatermarkCRUD(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	// Missing watermark returns ErrNotFound.
	if _, err := st.GetCollectionWatermark(ctx, "col-1", "id"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Insert watermark.
	if err := st.UpsertCollectionWatermark(ctx, &CollectionWatermark{
		CollectionID: "col-1",
		ColumnName:   "id",
		MaxValue:     "100",
		LastBizDate:  "2026-12-29",
		UpdatedAt:    1000,
	}); err != nil {
		t.Fatalf("UpsertCollectionWatermark insert: %v", err)
	}
	got, err := st.GetCollectionWatermark(ctx, "col-1", "id")
	if err != nil {
		t.Fatalf("GetCollectionWatermark: %v", err)
	}
	if got.MaxValue != "100" || got.LastBizDate != "2026-12-29" || got.UpdatedAt != 1000 {
		t.Fatalf("unexpected watermark: %+v", got)
	}

	// Update watermark on advance.
	if err := st.UpsertCollectionWatermark(ctx, &CollectionWatermark{
		CollectionID: "col-1",
		ColumnName:   "id",
		MaxValue:     "250",
		LastBizDate:  "2026-12-30",
		UpdatedAt:    2000,
	}); err != nil {
		t.Fatalf("UpsertCollectionWatermark update: %v", err)
	}
	got, err = st.GetCollectionWatermark(ctx, "col-1", "id")
	if err != nil {
		t.Fatalf("GetCollectionWatermark after update: %v", err)
	}
	if got.MaxValue != "250" || got.LastBizDate != "2026-12-30" || got.UpdatedAt != 2000 {
		t.Fatalf("unexpected updated watermark: %+v", got)
	}
}
