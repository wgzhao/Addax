package rdbms

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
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
	pkType, pkDBType, colNullable, err := r.probeSplitPkMeta(ctx, db, quotedTable, pk)
	if err != nil {
		return nil, false, err
	}

	if strings.EqualFold(strings.TrimSpace(r.param.SplitMode), "sample") {
		r.log().Warn(r.dialect.Name(), "splitMode=sample is deprecated and removed (avoids full-table ORDER BY scan); falling back to range splitting for table=%s", quotedTable)
	}

	var (
		queries []string
		ok      bool
	)
	switch pkType {
	case columnar.TypeLong:
		queries, ok, err = r.planIntRangeSplits(ctx, db, quotedTable, selectExpr, pk, targetSplits)
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		queries, ok, err = r.planTimeRangeSplits(ctx, db, quotedTable, selectExpr, pk, pkType, targetSplits)
	case columnar.TypeString:
		// Dialects like Oracle/PostgreSQL/MySQL map NUMBER/DECIMAL/NUMERIC/UNSIGNED BIGINT
		// to TypeString for precision preservation. Never emit quoted string range literals
		// against a numeric SQL column (causes ORA-01722 or wrong lexicographical order).
		if numericTypeRank(pkDBType) > 0 {
			queries, ok, err = r.planNumericRangeSplits(ctx, db, quotedTable, selectExpr, pk, targetSplits)
		} else {
			queries, ok, err = r.planStringRangeSplits(ctx, db, quotedTable, selectExpr, pk, targetSplits)
		}
	default:
		// Avoid running MIN/MAX on unsupported types (e.g., bool/bytes/double) where SQL engines may reject the aggregate.
		r.log().Warn(r.dialect.Name(), "splitPk=%s on table=%s has unsupported type=%s (dbType=%s); falling back to single split",
			splitPk, quotedTable, pkType.String(), pkDBType)
		return nil, false, nil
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

func (r *Reader) probeSplitPkMeta(ctx context.Context, db *sql.DB, quotedTable, quotedPK string) (columnar.DataType, string, bool, error) {
	probeSQL := fmt.Sprintf("SELECT %s FROM %s WHERE 1=0", quotedPK, quotedTable)
	start := time.Now()
	rows, err := db.QueryContext(ctx, probeSQL)
	elapsed := time.Since(start).Round(time.Millisecond)
	if err != nil {
		r.log().Error(r.dialect.Name(), "splitPk metadata probe failed for table=%s after %s (%s): %v",
			quotedTable, elapsed, probeSQL, err)
		return columnar.TypeLong, "", true, fmt.Errorf("%s reader probe splitPk %s on table %s failed after %s: %w",
			r.dialect.Name(), quotedPK, quotedTable, elapsed, err)
	}
	defer rows.Close()
	cts, err := rows.ColumnTypes()
	if err != nil {
		r.log().Error(r.dialect.Name(), "splitPk column type lookup failed for table=%s after %s (%s): %v",
			quotedTable, elapsed, probeSQL, err)
		return columnar.TypeLong, "", true, fmt.Errorf("%s reader splitPk column types on table %s failed: %w",
			r.dialect.Name(), quotedTable, err)
	}
	if len(cts) == 0 {
		r.log().Warn(r.dialect.Name(), "splitPk metadata probe returned no column types for table=%s (%s)", quotedTable, probeSQL)
		return columnar.TypeLong, "", true, fmt.Errorf("%s reader splitPk probe returned no column types for table %s",
			r.dialect.Name(), quotedTable)
	}
	nullable := true
	if n, ok := cts[0].Nullable(); ok {
		nullable = n
	}
	dbType := cts[0].DatabaseTypeName()
	return r.mapColumnType(cts[0]), dbType, nullable, nil
}

func (r *Reader) queryMinMax(
	ctx context.Context,
	db *sql.DB,
	quotedTable, pk string,
) (rawMin, rawMax any, ok bool, err error) {
	minMaxSQL := fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", pk, pk, quotedTable)
	if where := strings.TrimSpace(r.param.Where); where != "" {
		minMaxSQL += " WHERE " + where
	}

	start := time.Now()
	err = db.QueryRowContext(ctx, minMaxSQL).Scan(&rawMin, &rawMax)
	elapsed := time.Since(start).Round(time.Millisecond)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			r.log().Info(r.dialect.Name(), "min/max query for table=%s returned no rows in %s (%s)",
				quotedTable, elapsed, minMaxSQL)
			return nil, nil, false, nil
		}
		r.log().Error(r.dialect.Name(), "min/max query failed for table=%s after %s (%s): %v",
			quotedTable, elapsed, minMaxSQL, err)
		return nil, nil, false, fmt.Errorf("%s reader min/max probe for table %s failed after %s (%s): %w",
			r.dialect.Name(), quotedTable, elapsed, minMaxSQL, err)
	}
	if rawMin == nil || rawMax == nil {
		r.log().Info(r.dialect.Name(), "min/max query for table=%s returned NULL bound(s) in %s (%s): min=%v max=%v",
			quotedTable, elapsed, minMaxSQL, rawMin, rawMax)
		return nil, nil, false, nil
	}
	r.log().Debug(r.dialect.Name(), "min/max query for table=%s took %s (%s): min=%v max=%v",
		quotedTable, elapsed, minMaxSQL, rawMin, rawMax)
	return rawMin, rawMax, true, nil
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
	rawMin, rawMax, ok, err := r.queryMinMax(ctx, db, quotedTable, pk)
	if err != nil || !ok {
		return nil, false, err
	}
	minVal, ok1 := parseExactInt64(rawMin)
	maxVal, ok2 := parseExactInt64(rawMax)
	if !ok1 || !ok2 {
		r.log().Warn(r.dialect.Name(), "int splitPk=%s on table=%s returned non-int64 bounds (min=%T max=%T); falling back to single split",
			pk, quotedTable, rawMin, rawMax)
		return nil, false, nil
	}
	if minVal >= maxVal {
		r.log().Info(r.dialect.Name(), "int splitPk=%s on table=%s has collapsed range (min=%d max=%d); using single split",
			pk, quotedTable, minVal, maxVal)
		return nil, false, nil
	}
	return r.buildIntRangeQueries(quotedTable, selectExpr, pk, minVal, maxVal, targetSplits)
}

func (r *Reader) planNumericRangeSplits(
	ctx context.Context,
	db *sql.DB,
	quotedTable, selectExpr, pk string,
	targetSplits int,
) ([]string, bool, error) {
	rawMin, rawMax, ok, err := r.queryMinMax(ctx, db, quotedTable, pk)
	if err != nil || !ok {
		return nil, false, err
	}
	minVal, ok1 := parseExactInt64(rawMin)
	maxVal, ok2 := parseExactInt64(rawMax)
	if !ok1 || !ok2 {
		r.log().Warn(r.dialect.Name(), "numeric splitPk=%s on table=%s returned non-integer bounds (min=%v max=%v); falling back to single split",
			pk, quotedTable, rawMin, rawMax)
		return nil, false, nil
	}
	if minVal >= maxVal {
		r.log().Info(r.dialect.Name(), "numeric splitPk=%s on table=%s has collapsed range (min=%d max=%d); using single split",
			pk, quotedTable, minVal, maxVal)
		return nil, false, nil
	}
	return r.buildIntRangeQueries(quotedTable, selectExpr, pk, minVal, maxVal, targetSplits)
}

func (r *Reader) buildIntRangeQueries(
	quotedTable, selectExpr, pk string,
	minVal, maxVal int64,
	targetSplits int,
) ([]string, bool, error) {
	span := maxVal - minVal + 1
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
	cur := minVal
	for i := range numSplits {
		size := step
		if i < rem {
			size++
		}
		upper := cur + size
		var cond string
		if i == numSplits-1 {
			cond = fmt.Sprintf("%s >= %d AND %s <= %d", pk, cur, pk, maxVal)
		} else {
			cond = fmt.Sprintf("%s >= %d AND %s < %d", pk, cur, pk, upper)
		}
		queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s", selectExpr, quotedTable, r.appendWhere(cond)))
		cur = upper
	}
	return queries, true, nil
}

func parseExactInt64(val any) (int64, bool) {
	switch v := val.(type) {
	case int64:
		return v, true
	case int32:
		return int64(v), true
	case int16:
		return int64(v), true
	case int8:
		return int64(v), true
	case int:
		return int64(v), true
	case uint64:
		if v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint8:
		return int64(v), true
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		return n, err == nil
	case []byte:
		n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func (r *Reader) planTimeRangeSplits(
	ctx context.Context,
	db *sql.DB,
	quotedTable, selectExpr, pk string,
	pkType columnar.DataType,
	targetSplits int,
) ([]string, bool, error) {
	rawMin, rawMax, ok, err := r.queryMinMax(ctx, db, quotedTable, pk)
	if err != nil || !ok {
		return nil, false, err
	}
	minT, ok1 := anyToTimeUTC(rawMin)
	maxT, ok2 := anyToTimeUTC(rawMax)
	if !ok1 || !ok2 {
		r.log().Warn(r.dialect.Name(), "time splitPk=%s on table=%s returned unparseable bounds (min=%v max=%v); falling back to single split",
			pk, quotedTable, rawMin, rawMax)
		return nil, false, nil
	}
	if !maxT.After(minT) {
		r.log().Info(r.dialect.Name(), "time splitPk=%s on table=%s has collapsed range (min=%s max=%s); using single split",
			pk, quotedTable, minT.Format(time.RFC3339), maxT.Format(time.RFC3339))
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
