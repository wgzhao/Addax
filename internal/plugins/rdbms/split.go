package rdbms

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
)

// planSplitsForTable selects a lightweight MIN/MAX range split strategy based on the
// splitPk column type. Full-table ORDER BY sampling (legacy splitMode: "sample") has
// been removed to avoid expensive scans on large tables.
// Appends a dedicated IS NULL split only when the split key may contain NULLs
// (omitted for PRIMARY KEYs and columns reported NOT NULL by the driver).
func (r *Reader) planSplitsForTable(
	ctx context.Context,
	db *sql.DB,
	quotedTable string,
	selectExpr string,
	splitPk string,
	knownNotNull bool,
	targetSplits int,
) ([]string, bool, error) {
	if targetSplits <= 1 {
		return nil, false, nil
	}
	pk := r.dialect.QuoteIdent(splitPk)
	pkType, colNullable := r.probeSplitPkMeta(ctx, db, quotedTable, pk)

	if strings.EqualFold(strings.TrimSpace(r.param.SplitMode), "sample") {
		r.log().Warn(r.dialect.Name(), "splitMode=sample is deprecated and removed (avoids full-table ORDER BY scan); falling back to range splitting for table=%s", quotedTable)
	}

	var (
		queries []string
		ok      bool
		err     error
	)
	switch pkType {
	case columnar.TypeLong:
		queries, ok, err = r.planIntRangeSplits(ctx, db, quotedTable, selectExpr, pk, targetSplits)
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		queries, ok, err = r.planTimeRangeSplits(ctx, db, quotedTable, selectExpr, pk, pkType, targetSplits)
	case columnar.TypeString:
		// Lightweight MIN/MAX range splitting is not supported for string keys.
		return nil, false, nil
	default:
		// Try lightweight integer range splitting; fall back to single split if inapplicable.
		queries, ok, err = r.planIntRangeSplits(ctx, db, quotedTable, selectExpr, pk, targetSplits)
	}
	if err != nil || !ok {
		return queries, ok, err
	}
	includeNull := !knownNotNull && colNullable
	if includeNull {
		queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s", selectExpr, quotedTable, r.appendWhere(pk+" IS NULL")))
	}
	r.log().Info(r.dialect.Name(), "split table=%s key=%s type=%s nullable=%v -> %d split(s)",
		quotedTable, splitPk, pkType.String(), includeNull, len(queries))
	return queries, true, nil
}

func (r *Reader) probeSplitPkMeta(ctx context.Context, db *sql.DB, quotedTable, quotedPK string) (columnar.DataType, bool) {
	probeSQL := fmt.Sprintf("SELECT %s FROM %s WHERE 1=0", quotedPK, quotedTable)
	rows, err := db.QueryContext(ctx, probeSQL)
	if err != nil {
		return columnar.TypeLong, true
	}
	defer rows.Close()
	cts, err := rows.ColumnTypes()
	if err != nil || len(cts) == 0 {
		return columnar.TypeLong, true
	}
	nullable := true
	if n, ok := cts[0].Nullable(); ok {
		nullable = n
	}
	return r.dialect.MapSQLType(cts[0].DatabaseTypeName()), nullable
}

func (r *Reader) appendWhere(cond string) string {
	where := strings.TrimSpace(r.param.Where)
	if where == "" {
		return cond
	}
	return fmt.Sprintf("(%s) AND (%s)", where, cond)
}

func (r *Reader) planIntRangeSplits(
	ctx context.Context,
	db *sql.DB,
	quotedTable, selectExpr, pk string,
	targetSplits int,
) ([]string, bool, error) {
	minMaxSQL := fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", pk, pk, quotedTable)
	if where := strings.TrimSpace(r.param.Where); where != "" {
		minMaxSQL += " WHERE " + where
	}

	minMaxStart := time.Now()
	var minVal, maxVal sql.NullInt64
	if err := db.QueryRowContext(ctx, minMaxSQL).Scan(&minVal, &maxVal); err != nil {
		return nil, false, nil
	}
	r.log().Debug(r.dialect.Name(), "min/max query (%s) took %s: min=%v max=%v",
		minMaxSQL, time.Since(minMaxStart).Round(time.Millisecond), minVal.Int64, maxVal.Int64)
	if !minVal.Valid || !maxVal.Valid || minVal.Int64 >= maxVal.Int64 {
		return nil, false, nil
	}

	span := maxVal.Int64 - minVal.Int64 + 1
	numSplits := int64(targetSplits)
	if span < numSplits {
		numSplits = span
	}
	if numSplits <= 1 {
		return nil, false, nil
	}

	step := span / numSplits
	rem := span % numSplits

	queries := make([]string, 0, numSplits+1)
	cur := minVal.Int64
	for i := range numSplits {
		size := step
		if i < rem {
			size++
		}
		upper := cur + size
		var cond string
		if i == numSplits-1 {
			cond = fmt.Sprintf("%s >= %d AND %s <= %d", pk, cur, pk, maxVal.Int64)
		} else {
			cond = fmt.Sprintf("%s >= %d AND %s < %d", pk, cur, pk, upper)
		}
		queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s", selectExpr, quotedTable, r.appendWhere(cond)))
		cur = upper
	}
	return queries, true, nil
}

func (r *Reader) planTimeRangeSplits(
	ctx context.Context,
	db *sql.DB,
	quotedTable, selectExpr, pk string,
	pkType columnar.DataType,
	targetSplits int,
) ([]string, bool, error) {
	minMaxSQL := fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", pk, pk, quotedTable)
	if where := strings.TrimSpace(r.param.Where); where != "" {
		minMaxSQL += " WHERE " + where
	}

	var rawMin, rawMax any
	if err := db.QueryRowContext(ctx, minMaxSQL).Scan(&rawMin, &rawMax); err != nil {
		return nil, false, nil
	}
	minT, ok1 := anyToTimeUTC(rawMin)
	maxT, ok2 := anyToTimeUTC(rawMax)
	if !ok1 || !ok2 || !maxT.After(minT) {
		return nil, false, nil
	}

	spanUs := maxT.UnixMicro() - minT.UnixMicro()
	numSplits := int64(targetSplits)
	if pkType == columnar.TypeDate {
		// Date boundaries must align to whole days.
		days := spanUs / 86_400_000_000
		if days < 1 {
			return nil, false, nil
		}
		if days < numSplits {
			numSplits = days
		}
	}
	if numSplits <= 1 {
		return nil, false, nil
	}

	formatBound := func(us int64) string {
		t := time.UnixMicro(us).UTC()
		if pkType == columnar.TypeDate {
			return "'" + t.Format("2006-01-02") + "'"
		}
		return "'" + t.Format("2006-01-02 15:04:05") + "'"
	}

	boundaries := make([]string, 0, numSplits-1)
	stepUs := spanUs / numSplits
	prev := ""
	for i := int64(1); i < numSplits; i++ {
		b := formatBound(minT.UnixMicro() + stepUs*i)
		if b != prev {
			boundaries = append(boundaries, b)
			prev = b
		}
	}
	if len(boundaries) == 0 {
		return nil, false, nil
	}
	return r.buildBoundaryQueries(quotedTable, selectExpr, pk, boundaries), true, nil
}

func (r *Reader) buildBoundaryQueries(quotedTable, selectExpr, pk string, boundaries []string) []string {
	queries := make([]string, 0, len(boundaries)+2)
	// First range: pk < b[0]
	queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s",
		selectExpr, quotedTable, r.appendWhere(fmt.Sprintf("%s < %s", pk, boundaries[0]))))
	// Middle ranges: b[i-1] <= pk < b[i]
	for i := 1; i < len(boundaries); i++ {
		cond := fmt.Sprintf("%s >= %s AND %s < %s", pk, boundaries[i-1], pk, boundaries[i])
		queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s", selectExpr, quotedTable, r.appendWhere(cond)))
	}
	// Final range: pk >= b[last]
	queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s",
		selectExpr, quotedTable, r.appendWhere(fmt.Sprintf("%s >= %s", pk, boundaries[len(boundaries)-1]))))
	return queries
}

func anyToTimeUTC(v any) (time.Time, bool) {
	if v == nil {
		return time.Time{}, false
	}
	switch x := v.(type) {
	case time.Time:
		return x.UTC(), true
	case string:
		if t, err := parseFlexibleTime(x); err == nil {
			return t.UTC(), true
		}
	case []byte:
		if t, err := parseFlexibleTime(string(x)); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}
