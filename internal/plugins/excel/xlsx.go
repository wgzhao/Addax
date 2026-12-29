package excel

import (
	"archive/zip"
	"bufio"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
)

// xlsxWorkbook provides minimal stdlib-only streaming access to .xlsx sheets.
// It intentionally avoids heavy dependencies such as excelize/v2 and golang.org/x/text.
// If full Excel fidelity (complex number/locale formats, formula recalculation,
// encrypted workbooks, or styles/charts) is needed later, excelize can be reintroduced
// to replace this file.
type xlsxWorkbook struct {
	zr            *zip.ReadCloser
	sheets        []xlsxSheet
	sharedStrings []string
	cellXfs       []int
	numFmts       map[int]string
	date1904      bool
}

type xlsxSheet struct {
	name   string
	target string
}

func openXLSX(filePath string) (*xlsxWorkbook, error) {
	zr, err := zip.OpenReader(filePath)
	if err != nil {
		return nil, fmt.Errorf("open xlsx archive: %w", err)
	}
	wb := &xlsxWorkbook{
		zr:      zr,
		numFmts: map[int]string{},
	}
	if err := wb.loadMetadata(); err != nil {
		_ = zr.Close()
		return nil, err
	}
	return wb, nil
}

func (wb *xlsxWorkbook) Close() error {
	if wb.zr != nil {
		return wb.zr.Close()
	}
	return nil
}

func (wb *xlsxWorkbook) findFile(name string) *zip.File {
	clean := strings.TrimPrefix(path.Clean(name), "/")
	for _, f := range wb.zr.File {
		if strings.TrimPrefix(path.Clean(f.Name), "/") == clean {
			return f
		}
	}
	return nil
}

func (wb *xlsxWorkbook) loadMetadata() error {
	rels, err := wb.loadRels("xl/_rels/workbook.xml.rels")
	if err != nil {
		return err
	}
	if err := wb.loadWorkbook(rels); err != nil {
		return err
	}
	if err := wb.loadSharedStrings(); err != nil {
		return err
	}
	if err := wb.loadStyles(); err != nil {
		return err
	}
	return nil
}

func (wb *xlsxWorkbook) loadRels(relsPath string) (map[string]string, error) {
	out := map[string]string{}
	zf := wb.findFile(relsPath)
	if zf == nil {
		return out, nil
	}
	rc, err := zf.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	dec := xml.NewDecoder(rc)
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", relsPath, err)
		}
		se, ok := tok.(xml.StartElement)
		if !ok || se.Name.Local != "Relationship" {
			continue
		}
		var id, target string
		for _, a := range se.Attr {
			switch a.Name.Local {
			case "Id":
				id = a.Value
			case "Target":
				target = a.Value
			}
		}
		if id == "" || target == "" {
			continue
		}
		if strings.HasPrefix(target, "/") {
			target = strings.TrimPrefix(path.Clean(target), "/")
		} else {
			target = strings.TrimPrefix(path.Clean("xl/"+target), "/")
		}
		out[id] = target
	}
	return out, nil
}

func (wb *xlsxWorkbook) loadWorkbook(rels map[string]string) error {
	zf := wb.findFile("xl/workbook.xml")
	if zf == nil {
		return fmt.Errorf("missing xl/workbook.xml")
	}
	rc, err := zf.Open()
	if err != nil {
		return err
	}
	defer rc.Close()

	dec := xml.NewDecoder(rc)
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("parse xl/workbook.xml: %w", err)
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch se.Name.Local {
		case "workbookPr":
			for _, a := range se.Attr {
				if a.Name.Local == "date1904" && (a.Value == "1" || strings.EqualFold(a.Value, "true")) {
					wb.date1904 = true
				}
			}
		case "sheet":
			var name, rid string
			for _, a := range se.Attr {
				switch a.Name.Local {
				case "name":
					name = a.Value
				case "id":
					rid = a.Value
				}
			}
			target := rels[rid]
			if name != "" && target != "" {
				wb.sheets = append(wb.sheets, xlsxSheet{name: name, target: target})
			}
		}
	}
	return nil
}

func (wb *xlsxWorkbook) loadSharedStrings() error {
	zf := wb.findFile("xl/sharedStrings.xml")
	if zf == nil {
		return nil
	}
	rc, err := zf.Open()
	if err != nil {
		return err
	}
	defer rc.Close()

	dec := xml.NewDecoder(rc)
	var inSI, inText bool
	var buf strings.Builder
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("parse xl/sharedStrings.xml: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "si":
				inSI = true
				buf.Reset()
			case "t":
				if inSI {
					inText = true
				}
			}
		case xml.CharData:
			if inSI && inText {
				buf.Write(t)
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "t":
				inText = false
			case "si":
				wb.sharedStrings = append(wb.sharedStrings, buf.String())
				inSI = false
			}
		}
	}
	return nil
}

func (wb *xlsxWorkbook) loadStyles() error {
	zf := wb.findFile("xl/styles.xml")
	if zf == nil {
		return nil
	}
	rc, err := zf.Open()
	if err != nil {
		return err
	}
	defer rc.Close()

	dec := xml.NewDecoder(rc)
	var inCellXfs bool
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("parse xl/styles.xml: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "numFmt":
				var id int
				var code string
				hasID := false
				for _, a := range t.Attr {
					switch a.Name.Local {
					case "numFmtId":
						if v, verr := strconv.Atoi(a.Value); verr == nil {
							id = v
							hasID = true
						}
					case "formatCode":
						code = a.Value
					}
				}
				if hasID {
					wb.numFmts[id] = code
				}
			case "cellXfs":
				inCellXfs = true
			case "xf":
				if inCellXfs {
					numFmtID := 0
					for _, a := range t.Attr {
						if a.Name.Local == "numFmtId" {
							if v, verr := strconv.Atoi(a.Value); verr == nil {
								numFmtID = v
							}
						}
					}
					wb.cellXfs = append(wb.cellXfs, numFmtID)
				}
			}
		case xml.EndElement:
			if t.Name.Local == "cellXfs" {
				inCellXfs = false
			}
		}
	}
	return nil
}

func (wb *xlsxWorkbook) firstSheetName() string {
	if len(wb.sheets) == 0 {
		return ""
	}
	return wb.sheets[0].name
}

func (wb *xlsxWorkbook) isDateStyle(styleIdx int) bool {
	if styleIdx < 0 || styleIdx >= len(wb.cellXfs) {
		return false
	}
	id := wb.cellXfs[styleIdx]
	switch {
	case id >= 14 && id <= 22:
		return true
	case id >= 27 && id <= 36:
		return true
	case id >= 45 && id <= 47:
		return true
	case id >= 50 && id <= 58:
		return true
	}
	code, ok := wb.numFmts[id]
	if !ok {
		return false
	}
	return isDateFormatCode(code)
}

func isDateFormatCode(code string) bool {
	if code == "" || strings.EqualFold(code, "general") {
		return false
	}
	// Strip quoted literals, bracketed modifiers (e.g. [Red], [$¥-804]), and escaped chars.
	var stripped strings.Builder
	inQuote := false
	inBracket := false
	for i := 0; i < len(code); i++ {
		c := code[i]
		if c == '"' {
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		if c == '\\' {
			i++
			continue
		}
		if c == '[' {
			inBracket = true
			continue
		}
		if c == ']' {
			inBracket = false
			continue
		}
		if inBracket {
			continue
		}
		if c == ';' {
			break
		}
		stripped.WriteByte(c)
	}
	s := strings.ToLower(stripped.String())
	for i := range len(s) {
		switch s[i] {
		case 'y', 'm', 'd', 'h', 's':
			return true
		}
	}
	return false
}

func (wb *xlsxWorkbook) formatSerialDate(serial float64) string {
	var base time.Time
	if wb.date1904 {
		base = time.Date(1904, 1, 1, 0, 0, 0, 0, time.UTC)
	} else {
		// Excel 1900 epoch intentionally treats 1900 as a leap year (Lotus 1-2-3 bug).
		base = time.Date(1899, 12, 30, 0, 0, 0, 0, time.UTC)
		if serial > 0 && serial < 60 {
			serial += 1
		}
	}
	days := math.Floor(serial)
	frac := serial - days
	secs := math.Round(frac * 86400)
	t := base.Add(time.Duration(days)*24*time.Hour + time.Duration(secs)*time.Second).UTC()
	if secs == 0 {
		return t.Format("2006-01-02")
	}
	return t.Format("2006-01-02 15:04:05")
}

func (wb *xlsxWorkbook) openRows(sheetName string) (*xlsxRows, error) {
	var target string
	for _, s := range wb.sheets {
		if s.name == sheetName {
			target = s.target
			break
		}
	}
	if target == "" {
		return nil, fmt.Errorf("sheet %q not found", sheetName)
	}
	zf := wb.findFile(target)
	if zf == nil {
		return nil, fmt.Errorf("sheet file %q not found in archive", target)
	}
	rc, err := zf.Open()
	if err != nil {
		return nil, err
	}
	return &xlsxRows{
		wb:  wb,
		rc:  rc,
		dec: xml.NewDecoder(rc),
	}, nil
}

type xlsxRows struct {
	wb      *xlsxWorkbook
	rc      io.ReadCloser
	dec     *xml.Decoder
	vals    []string
	isBools []bool
	err     error
	done    bool
}

func (r *xlsxRows) Next() bool {
	if r.done || r.err != nil {
		return false
	}
	r.vals = r.vals[:0]
	r.isBools = r.isBools[:0]

	var (
		inRow      bool
		inCell     bool
		inValue    bool
		inInline   bool
		inText     bool
		cellType   string
		styleIdx   int
		cellColIdx int
		nextColIdx int
		buf        strings.Builder
	)

	for {
		tok, err := r.dec.Token()
		if errors.Is(err, io.EOF) {
			r.done = true
			return false
		}
		if err != nil {
			r.err = err
			return false
		}

		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "row":
				inRow = true
				nextColIdx = 0
				r.vals = r.vals[:0]
				r.isBools = r.isBools[:0]
			case "c":
				if !inRow {
					continue
				}
				inCell = true
				cellType = ""
				styleIdx = -1
				cellColIdx = nextColIdx
				buf.Reset()
				for _, a := range t.Attr {
					switch a.Name.Local {
					case "t":
						cellType = a.Value
					case "s":
						if v, verr := strconv.Atoi(a.Value); verr == nil {
							styleIdx = v
						}
					case "r":
						if col, ok := parseCellColIndex(a.Value); ok {
							cellColIdx = col
						}
					}
				}
				nextColIdx = cellColIdx + 1
			case "v":
				if inCell {
					inValue = true
				}
			case "is":
				if inCell {
					inInline = true
				}
			case "t":
				if inCell && inInline {
					inText = true
				}
			}
		case xml.CharData:
			if inValue || (inInline && inText) {
				buf.Write(t)
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "v":
				inValue = false
			case "t":
				inText = false
			case "is":
				inInline = false
			case "c":
				if !inCell {
					continue
				}
				inCell = false
				val, isBool := r.decodeCell(cellType, styleIdx, buf.String())
				for len(r.vals) <= cellColIdx {
					r.vals = append(r.vals, "")
					r.isBools = append(r.isBools, false)
				}
				r.vals[cellColIdx] = val
				r.isBools[cellColIdx] = isBool
			case "row":
				if inRow {
					return true
				}
			}
		}
	}
}

func (r *xlsxRows) decodeCell(cellType string, styleIdx int, raw string) (string, bool) {
	switch cellType {
	case "s":
		idx, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || idx < 0 || idx >= len(r.wb.sharedStrings) {
			return raw, false
		}
		return r.wb.sharedStrings[idx], false
	case "b":
		trimmed := strings.TrimSpace(raw)
		if trimmed == "1" || strings.EqualFold(trimmed, "true") {
			return "TRUE", true
		}
		return "FALSE", true
	case "inlineStr", "str", "e", "d":
		return raw, false
	default:
		if raw != "" && styleIdx >= 0 && r.wb.isDateStyle(styleIdx) {
			if serial, err := strconv.ParseFloat(strings.TrimSpace(raw), 64); err == nil {
				return r.wb.formatSerialDate(serial), false
			}
		}
		return raw, false
	}
}

func (r *xlsxRows) Columns() ([]string, []bool) {
	return r.vals, r.isBools
}

func (r *xlsxRows) Error() error {
	return r.err
}

func (r *xlsxRows) Close() error {
	if r.rc != nil {
		return r.rc.Close()
	}
	return nil
}

func parseCellColIndex(ref string) (int, bool) {
	if ref == "" {
		return 0, false
	}
	col := 0
	found := false
	for i := range len(ref) {
		c := ref[i]
		if c >= 'A' && c <= 'Z' {
			col = col*26 + int(c-'A'+1)
			found = true
		} else if c >= 'a' && c <= 'z' {
			col = col*26 + int(c-'a'+1)
			found = true
		} else {
			break
		}
	}
	if !found || col <= 0 {
		return 0, false
	}
	return col - 1, true
}

func colIndexToName(col int) string {
	var buf [8]byte
	i := len(buf)
	n := col + 1
	for n > 0 {
		n--
		i--
		buf[i] = byte('A' + n%26)
		n /= 26
	}
	return string(buf[i:])
}

type xlsxStreamWriter struct {
	file      *os.File
	zw        *zip.Writer
	sw        *bufio.Writer
	sheetName string
	closed    bool
}

func newXLSXStreamWriter(filePath, sheetName string) (*xlsxStreamWriter, error) {
	if sheetName == "" {
		sheetName = "Sheet1"
	}
	f, err := os.Create(filePath)
	if err != nil {
		return nil, err
	}
	zw := zip.NewWriter(f)
	sheetEntry, err := zw.Create("xl/worksheets/sheet1.xml")
	if err != nil {
		_ = zw.Close()
		_ = f.Close()
		return nil, err
	}
	sw := bufio.NewWriterSize(sheetEntry, 64*1024)
	if _, err := sw.WriteString(`<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` +
		`<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>`); err != nil {
		_ = zw.Close()
		_ = f.Close()
		return nil, err
	}
	return &xlsxStreamWriter{
		file:      f,
		zw:        zw,
		sw:        sw,
		sheetName: sheetName,
	}, nil
}

func (w *xlsxStreamWriter) writeRow(rowIdx int, values []any) error {
	fmt.Fprintf(w.sw, `<row r="%d">`, rowIdx)
	for colIdx, v := range values {
		if v == nil {
			continue
		}
		ref := colIndexToName(colIdx) + strconv.Itoa(rowIdx)
		switch val := v.(type) {
		case string:
			preserve := ""
			if strings.HasPrefix(val, " ") || strings.HasSuffix(val, " ") ||
				strings.HasPrefix(val, "\t") || strings.HasSuffix(val, "\t") ||
				strings.ContainsAny(val, "\r\n") {
				preserve = ` xml:space="preserve"`
			}
			fmt.Fprintf(w.sw, `<c r="%s" t="inlineStr"><is><t%s>`, ref, preserve)
			if err := xml.EscapeText(w.sw, []byte(val)); err != nil {
				return err
			}
			_, _ = w.sw.WriteString(`</t></is></c>`)
		case int64:
			fmt.Fprintf(w.sw, `<c r="%s"><v>%d</v></c>`, ref, val)
		case int:
			fmt.Fprintf(w.sw, `<c r="%s"><v>%d</v></c>`, ref, val)
		case float64:
			fmt.Fprintf(w.sw, `<c r="%s"><v>%s</v></c>`, ref, strconv.FormatFloat(val, 'g', -1, 64))
		case bool:
			b := "0"
			if val {
				b = "1"
			}
			fmt.Fprintf(w.sw, `<c r="%s" t="b"><v>%s</v></c>`, ref, b)
		default:
			s := fmt.Sprint(val)
			fmt.Fprintf(w.sw, `<c r="%s" t="inlineStr"><is><t>`, ref)
			if err := xml.EscapeText(w.sw, []byte(s)); err != nil {
				return err
			}
			_, _ = w.sw.WriteString(`</t></is></c>`)
		}
	}
	_, err := w.sw.WriteString(`</row>`)
	return err
}

func (w *xlsxStreamWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if _, err := w.sw.WriteString(`</sheetData></worksheet>`); err != nil {
		_ = w.zw.Close()
		_ = w.file.Close()
		return err
	}
	if err := w.sw.Flush(); err != nil {
		_ = w.zw.Close()
		_ = w.file.Close()
		return err
	}

	var escapedSheet strings.Builder
	_ = xml.EscapeText(&escapedSheet, []byte(w.sheetName))

	parts := []struct {
		name string
		body string
	}{
		{
			name: "[Content_Types].xml",
			body: `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` +
				`<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">` +
				`<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>` +
				`<Default Extension="xml" ContentType="application/xml"/>` +
				`<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>` +
				`<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>` +
				`</Types>`,
		},
		{
			name: "_rels/.rels",
			body: `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` +
				`<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">` +
				`<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>` +
				`</Relationships>`,
		},
		{
			name: "xl/workbook.xml",
			body: `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` +
				`<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" ` +
				`xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">` +
				`<sheets><sheet name="` + escapedSheet.String() + `" sheetId="1" r:id="rId1"/></sheets>` +
				`</workbook>`,
		},
		{
			name: "xl/_rels/workbook.xml.rels",
			body: `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` +
				`<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">` +
				`<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>` +
				`</Relationships>`,
		},
	}
	for _, p := range parts {
		entry, err := w.zw.Create(p.name)
		if err != nil {
			_ = w.zw.Close()
			_ = w.file.Close()
			return err
		}
		if _, err := io.WriteString(entry, p.body); err != nil {
			_ = w.zw.Close()
			_ = w.file.Close()
			return err
		}
	}

	if err := w.zw.Close(); err != nil {
		_ = w.file.Close()
		return err
	}
	return w.file.Close()
}

func (w *xlsxStreamWriter) Abort() {
	if w.closed {
		return
	}
	w.closed = true
	_ = w.zw.Close()
	_ = w.file.Close()
}
