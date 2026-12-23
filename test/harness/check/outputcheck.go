package check

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// CheckOutputLeaks checks EL-1 on the errors of ops, on the RowErrors of
// their results, and on the server log lines lines: no value that a secret
// or the data of the load holds appears in an error, a RowError, or a log
// line. The values are each page_token that the
// history sent or got, each receipt that it sent or got, and the markers
// PageTokenMarker, MarkerReceipt, MarkerEventName, with which each name of
// an event of the load begins, SwitchLabelMarker, the label of ORDER BY
// SWITCH that no branch has, and FingerprintMarker, with which each
// idempotency_fingerprint begins, and each fence_token that the history
// sent, and the 43 characters after its prefix. An idempotency_fingerprint
// is bytes, so the checks also look for the hex and the standard base64 of
// each, and of FingerprintMarker. It also checks the errors of the lone settlements of
// the record of the Consumers consumes, with the receipts of its
// deliveries.
func CheckOutputLeaks(ops []history.Op, consumes []history.ConsumeRecord, lines []LogLine) []history.Violation {
	return checkOutputLeaks(ops, nil, consumes, lines)
}

// CheckOutputLeaks checks EL-1 on the history that c checked, reusing its
// parsed statements.
func (c *TxChecker) CheckOutputLeaks(consumes []history.ConsumeRecord, lines []LogLine) []history.Violation {
	return checkOutputLeaks(c.ops, c.probes.Statements(), consumes, lines)
}

const staticTokenPrefix = "osmia_tok_"

func checkOutputLeaks(ops []history.Op, parsed [][]syntax.Statement, consumes []history.ConsumeRecord, lines []LogLine) []history.Violation {
	values := map[string]string{
		staticTokenPrefix:                                    "a static token prefix (osmia_tok_)",
		workload.PageTokenMarker:                             "a page_token",
		workload.MarkerReceipt:                               "a receipt",
		workload.MarkerEventName:                             "a name of an event",
		workload.SwitchLabelMarker:                           "a label of ORDER BY SWITCH",
		workload.FingerprintMarker:                           "an idempotency_fingerprint",
		workload.StepParamSentinel:                           "a step_params value",
		strconv.FormatInt(workload.AssertTargetSentinel, 10): "an assert target parameter value",
	}
	keep := func(v, what string) {
		if v != "" {
			values[v] = what
		}
	}
	keepBytes := func(v string) {
		if v == "" {
			return
		}
		keep(v, "an idempotency_fingerprint")
		keep(hex.EncodeToString([]byte(v)), "an idempotency_fingerprint in hex")
		keep(strings.ToUpper(hex.EncodeToString([]byte(v))), "an idempotency_fingerprint in hex")
		// The base64 of a prefix whose length is a multiple of three is a
		// prefix of the base64 of the whole.
		keep(base64.StdEncoding.EncodeToString([]byte(v[:len(v)-len(v)%3])), "an idempotency_fingerprint in base64")
	}
	keepBytes(workload.FingerprintMarker)
	fenceTexts := fencecheck.FenceTokenTexts(ops)
	for _, v := range slices.Sorted(maps.Keys(fenceTexts)) {
		keep(v, fenceTexts[v])
	}
	for _, rc := range consumes {
		if rc.Delivery != nil {
			keep(rc.Delivery.Receipt, "a receipt")
		}
	}
	for i, op := range ops {
		if op.Request != nil {
			op.Request.Match(history.RequestBodyCases[struct{}]{
				ExecuteTx: func(b history.ExecuteTxRequest) struct{} {
					for _, s := range b.Settlements {
						keep(s.Receipt, "a receipt")
					}
					return struct{}{}
				},
				Query: func(history.QueryRequest) struct{} { return struct{}{} },
				Transaction: func(b history.TransactionRequest) struct{} {
					if fp, ok := b.Fingerprint.Get(); ok {
						keepBytes(fp)
					}
					return struct{}{}
				},
			})
			for j, st := range op.Request.Steps() {
				keep(st.PageToken, "a page_token")
				if len(st.Params) == 0 {
					continue
				}
				var stmt syntax.Statement
				if i < len(parsed) && j < len(parsed[i]) {
					stmt = parsed[i][j]
				} else if p, err := syntax.Parse(st.SQL); err == nil {
					stmt = p.Statement
				}
				if isReceiptStatement(stmt) {
					for _, v := range st.Params {
						if v.String != nil {
							keep(*v.String, "a receipt")
						}
					}
				}
			}
		}
		if op.Response == nil {
			continue
		}
		for _, e := range op.Response.Emits {
			keep(e.Receipt, "a receipt")
		}
		for _, sr := range op.Response.Results {
			keep(sr.NextPageToken, "a page_token")
			keep(sr.PrevPageToken, "a page_token")
			col := slices.IndexFunc(sr.Columns, func(c history.Column) bool { return c.Name == "_receipt" })
			for _, row := range sr.Rows {
				if col >= 0 && row[col].String != nil {
					keep(*row[col].String, "a receipt")
				}
			}
		}
	}
	secrets := slices.Sorted(maps.Keys(values))
	leak := func(text string) (string, bool) {
		for _, v := range secrets {
			if strings.Contains(text, v) {
				return values[v], true
			}
		}
		return "", false
	}
	var vs []history.Violation
	for _, op := range ops {
		if op.Error == "" {
			continue
		}
		if what, ok := leak(op.Error); ok {
			vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the error of operation %d holds %s", op.ID, what)})
		}
	}
	for _, rc := range consumes {
		if rc.Settle == nil || rc.Settle.Error == "" {
			continue
		}
		if what, ok := leak(rc.Settle.Error); ok {
			vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the error of the lone settlement of record %d of the Consumers holds %s", rc.Index, what)})
		}
	}
	for _, op := range ops {
		if op.Response == nil {
			continue
		}
		for j, sr := range op.Response.Results {
			for _, re := range sr.RowErrors {
				texts := []string{re.Message}
				for _, k := range slices.Sorted(maps.Keys(re.Metadata)) {
					texts = append(texts, k, re.Metadata[k])
				}
				for _, text := range texts {
					if what, ok := leak(text); ok {
						vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the RowError of the input row %d of the statement %d of operation %d holds %s", re.RowIndex, j, op.ID, what)})
						break
					}
				}
			}
			for _, col := range sr.Columns {
				if what, ok := leak(col.Name); ok {
					vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("column %q of statement %d of operation %d holds %s", col.Name, j, op.ID, what)})
				}
			}
			for ri, row := range sr.Rows {
				for ci, v := range row {
					if v.String != nil && strings.Contains(*v.String, staticTokenPrefix) {
						vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("result row %d col %d of statement %d of operation %d holds a static token prefix (osmia_tok_)", ri, ci, j, op.ID)})
					}
					if v.Bytes != nil {
						raw, derr := hex.DecodeString(*v.Bytes)
						if strings.Contains(*v.Bytes, staticTokenPrefix) || (derr == nil && bytes.Contains(raw, []byte(staticTokenPrefix))) {
							vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("result row %d col %d of statement %d of operation %d holds a static token prefix (osmia_tok_)", ri, ci, j, op.ID)})
						}
					}
				}
			}
		}
	}
	for idx, l := range lines {
		if what, ok := leak(l.Text); ok {
			vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the server log line %d (event %q) holds %s", idx, l.Event, what)})
		}
	}
	return vs
}

// NamedBytes labels a raw byte slice scanned for EL-1 token leaks.
type NamedBytes struct {
	Name string
	Data []byte
}

// TokenLeakSurfaces collects every raw wire, metadata, log, view, harness,
// record, WAL, and on-disk surface scanned for osmia_tok_ substrings under EL-1.
type TokenLeakSurfaces struct {
	WireFrames    []NamedBytes
	ErrorMetadata []NamedBytes
	Logs          []LogLine
	SystemViews   []NamedBytes
	HistoryFiles  []NamedBytes
	IdemRecords   []NamedBytes
	WALFiles      []NamedBytes
	DiskFiles     []NamedBytes
}

// CheckTokenLeaks scans every surface in surfaces for any occurrence of
// osmia_tok_ and returns one EL-1 violation per leaking item.
func CheckTokenLeaks(surfaces TokenLeakSurfaces) []history.Violation {
	var vs []history.Violation
	needle := []byte(staticTokenPrefix)
	scanSlice := func(kind string, items []NamedBytes) {
		for _, item := range items {
			if bytes.Contains(item.Data, needle) {
				vs = append(vs, history.Violation{
					Check:     history.CheckNameOutput,
					Invariant: "EL-1",
					Message:   fmt.Sprintf("%s %q holds %s", kind, item.Name, staticTokenPrefix),
				})
			}
		}
	}
	scanSlice("wire frame", surfaces.WireFrames)
	scanSlice("error metadata", surfaces.ErrorMetadata)
	for idx, l := range surfaces.Logs {
		if strings.Contains(l.Text, staticTokenPrefix) {
			vs = append(vs, history.Violation{
				Check:     history.CheckNameOutput,
				Invariant: "EL-1",
				Message:   fmt.Sprintf("the server log line %d (event %q) holds %s", idx, l.Event, staticTokenPrefix),
			})
		}
	}
	scanSlice("system view output", surfaces.SystemViews)
	scanSlice("history file", surfaces.HistoryFiles)
	scanSlice("idempotency record", surfaces.IdemRecords)
	scanSlice("WAL file", surfaces.WALFiles)
	scanSlice("disk file", surfaces.DiskFiles)
	return vs
}

// ScanDirForTokenLeaks walks dir and scans every regular file (except files
// whose base name is in excludeBaseNames) for any osmia_tok_ substring using
// bounded chunked reads that catch matches spanning chunk boundaries.
func ScanDirForTokenLeaks(dir string, excludeBaseNames ...string) ([]history.Violation, error) {
	excluded := make(map[string]bool, len(excludeBaseNames))
	for _, name := range excludeBaseNames {
		excluded[name] = true
	}
	needle := []byte(staticTokenPrefix)
	overlapLen := len(needle) - 1
	buf := make([]byte, 32*1024+overlapLen)
	var vs []history.Violation
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() || !d.Type().IsRegular() || excluded[d.Name()] {
			return nil
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		carry := 0
		found := false
		for {
			n, rerr := f.Read(buf[carry:])
			chunk := buf[:carry+n]
			if n > 0 && bytes.Contains(chunk, needle) {
				found = true
				break
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				_ = f.Close()
				return rerr
			}
			if len(chunk) >= overlapLen {
				copy(buf[:overlapLen], chunk[len(chunk)-overlapLen:])
				carry = overlapLen
			} else {
				copy(buf[:len(chunk)], chunk)
				carry = len(chunk)
			}
		}
		if cerr := f.Close(); cerr != nil {
			return cerr
		}
		if found {
			rel, rerr := filepath.Rel(dir, path)
			if rerr != nil {
				rel = path
			}
			vs = append(vs, history.Violation{
				Check:     history.CheckNameOutput,
				Invariant: "EL-1",
				Message:   fmt.Sprintf("disk file %q holds %s", rel, staticTokenPrefix),
			})
		}
		return nil
	})
	return vs, err
}

func isReceiptStatement(stmt syntax.Statement) bool {
	switch stmt.(type) {
	case *syntax.Cancel, *syntax.Settle:
		return true
	}
	return false
}
