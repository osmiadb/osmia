package check

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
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
// line.
func CheckOutputLeaks(ops []history.Op, consumes []history.ConsumeRecord, lines []LogLine) []history.Violation {
	return checkOutputLeaks(ops, nil, consumes, lines, SecretWatch{})
}

// CheckOutputLeaksWithSecrets checks EL-1 including minted raw JWT bearer
// strings and non-audit JWT subject log scans from watch.
func CheckOutputLeaksWithSecrets(ops []history.Op, consumes []history.ConsumeRecord, lines []LogLine, watch SecretWatch) []history.Violation {
	return checkOutputLeaks(ops, nil, consumes, lines, watch)
}

// CheckOutputLeaks checks EL-1 on the history that c checked, reusing its
// parsed statements.
func (c *TxChecker) CheckOutputLeaks(consumes []history.ConsumeRecord, lines []LogLine) []history.Violation {
	return checkOutputLeaks(c.ops, c.probes.Statements(), consumes, lines, SecretWatch{})
}

// CheckOutputLeaksWithSecrets checks EL-1 on c's history including watch.
func (c *TxChecker) CheckOutputLeaksWithSecrets(consumes []history.ConsumeRecord, lines []LogLine, watch SecretWatch) []history.Violation {
	return checkOutputLeaks(c.ops, c.probes.Statements(), consumes, lines, watch)
}

const (
	staticTokenPrefix = "osmia_tok_"
	// JWTHeaderCanary matches base64url-encoded JWS headers beginning with
	// {"alg":" as produced by sorted-key JSON marshaling.
	JWTHeaderCanary = "eyJhbGciOi"
)

// SecretWatch carries per-run minted raw JWT bearer strings and JWT subjects
// scanned under EL-1 without mutable package state.
type SecretWatch struct {
	RawJWTs  []string
	Subjects []string
}

func tokenNeedles(watch SecretWatch) []struct {
	needle string
	label  string
} {
	out := []struct {
		needle string
		label  string
	}{
		{needle: staticTokenPrefix, label: staticTokenPrefix},
		{needle: JWTHeaderCanary, label: "a JWS header canary (" + JWTHeaderCanary + ")"},
	}
	seen := map[string]bool{staticTokenPrefix: true, JWTHeaderCanary: true}
	for _, raw := range watch.RawJWTs {
		if raw != "" && !seen[raw] {
			seen[raw] = true
			out = append(out, struct {
				needle string
				label  string
			}{needle: raw, label: "a minted raw JWT"})
		}
	}
	return out
}

func collectSubjects(ops []history.Op, consumes []history.ConsumeRecord, watch SecretWatch) []string {
	seen := map[string]bool{}
	add := func(s string) {
		if s != "" && !seen[s] {
			seen[s] = true
		}
	}
	for _, s := range watch.Subjects {
		add(s)
	}
	for _, op := range ops {
		if op.Request != nil {
			if s, ok := op.Request.Subject.Get(); ok {
				add(s)
			}
		}
	}
	for _, rc := range consumes {
		if s, ok := rc.Subject.Get(); ok {
			add(s)
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

func jsonValueContains(v any, sub string) bool {
	switch x := v.(type) {
	case string:
		return strings.Contains(x, sub)
	case []any:
		for _, elem := range x {
			if jsonValueContains(elem, sub) {
				return true
			}
		}
	case map[string]any:
		for _, k := range slices.Sorted(maps.Keys(x)) {
			if strings.Contains(k, sub) || jsonValueContains(x[k], sub) {
				return true
			}
		}
	}
	return false
}

func checkNonAuditSubjectLogs(lines []LogLine, subjects []string) []history.Violation {
	if len(subjects) == 0 || len(lines) == 0 {
		return nil
	}
	var vs []history.Violation
	for idx, l := range lines {
		category := ""
		var doc map[string]any
		isJSON := json.Unmarshal([]byte(l.Text), &doc) == nil && doc != nil
		if isJSON {
			if cat, ok := doc["category"].(string); ok {
				category = cat
			}
		}
		if category == "audit" {
			continue
		}
		for _, sub := range subjects {
			found := strings.Contains(l.Text, sub)
			if !found && isJSON {
				found = jsonValueContains(doc, sub)
			}
			if found {
				vs = append(vs, history.Violation{
					Check:     history.CheckNameOutput,
					Invariant: "EL-1",
					Message:   fmt.Sprintf("the non-audit server log line %d (event %q, category %q) holds a JWT subject", idx, l.Event, category),
				})
				break
			}
		}
	}
	return vs
}

func checkOutputLeaks(ops []history.Op, parsed [][]syntax.Statement, consumes []history.ConsumeRecord, lines []LogLine, watch SecretWatch) []history.Violation {
	needles := tokenNeedles(watch)
	values := map[string]string{
		workload.PageTokenMarker:                             "a page_token",
		workload.MarkerReceipt:                               "a receipt",
		workload.MarkerEventName:                             "a name of an event",
		workload.SwitchLabelMarker:                           "a label of ORDER BY SWITCH",
		workload.FingerprintMarker:                           "an idempotency_fingerprint",
		workload.StepParamSentinel:                           "a step_params value",
		strconv.FormatInt(workload.AssertTargetSentinel, 10): "an assert target parameter value",
	}
	for _, n := range needles {
		values[n.needle] = n.label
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
				Control: func(history.ControlRequest) struct{} { return struct{}{} },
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
					if v.String != nil {
						for _, n := range needles {
							if strings.Contains(*v.String, n.needle) {
								vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("result row %d col %d of statement %d of operation %d holds %s", ri, ci, j, op.ID, n.label)})
								break
							}
						}
					}
					if v.Bytes != nil {
						raw, derr := hex.DecodeString(*v.Bytes)
						for _, n := range needles {
							if strings.Contains(*v.Bytes, n.needle) || (derr == nil && bytes.Contains(raw, []byte(n.needle))) {
								vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("result row %d col %d of statement %d of operation %d holds %s", ri, ci, j, op.ID, n.label)})
								break
							}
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
	vs = append(vs, checkNonAuditSubjectLogs(lines, collectSubjects(ops, consumes, watch))...)
	return vs
}

// NamedBytes labels a raw byte slice scanned for EL-1 token leaks.
type NamedBytes struct {
	Name string
	Data []byte
}

// TokenLeakSurfaces collects the encoded in-memory harness artifacts scanned
// for osmia_tok_ substrings under EL-1. Error metadata and system view rows are
// already serialized inside History. On-disk WAL, shard, and spec files are
// scanned separately in bounded chunks by ScanDirForTokenLeaks.
type TokenLeakSurfaces struct {
	Logs     []LogLine
	History  []NamedBytes
	Consumes []NamedBytes
	Commits  []NamedBytes
}

// CheckTokenLeaks scans every surface in surfaces for any occurrence of
// osmia_tok_ or JWTHeaderCanary and returns one EL-1 violation per leaking item.
func CheckTokenLeaks(surfaces TokenLeakSurfaces) []history.Violation {
	return CheckTokenLeaksWithSecrets(surfaces, SecretWatch{})
}

// CheckTokenLeaksWithSecrets scans every surface in surfaces for osmia_tok_,
// JWTHeaderCanary, every raw JWT in watch.RawJWTs, and any JWT subject in a
// non-audit JSON log line.
func CheckTokenLeaksWithSecrets(surfaces TokenLeakSurfaces, watch SecretWatch) []history.Violation {
	needles := tokenNeedles(watch)
	var vs []history.Violation
	scanSlice := func(kind string, items []NamedBytes) {
		for _, item := range items {
			for _, n := range needles {
				if bytes.Contains(item.Data, []byte(n.needle)) {
					vs = append(vs, history.Violation{
						Check:     history.CheckNameOutput,
						Invariant: "EL-1",
						Message:   fmt.Sprintf("%s %q holds %s", kind, item.Name, n.label),
					})
					break
				}
			}
		}
	}
	for idx, l := range surfaces.Logs {
		for _, n := range needles {
			if strings.Contains(l.Text, n.needle) {
				vs = append(vs, history.Violation{
					Check:     history.CheckNameOutput,
					Invariant: "EL-1",
					Message:   fmt.Sprintf("the server log line %d (event %q) holds %s", idx, l.Event, n.label),
				})
				break
			}
		}
	}
	vs = append(vs, checkNonAuditSubjectLogs(surfaces.Logs, collectSubjects(nil, nil, watch))...)
	scanSlice("history", surfaces.History)
	scanSlice("consumes", surfaces.Consumes)
	scanSlice("commits", surfaces.Commits)
	return vs
}

// ScanDirForTokenLeaks walks dir and scans every regular file (except files
// whose base name is in excludeBaseNames) for any osmia_tok_ or
// JWTHeaderCanary substring using bounded chunked reads that catch matches
// spanning chunk boundaries.
func ScanDirForTokenLeaks(dir string, excludeBaseNames ...string) ([]history.Violation, error) {
	return ScanDirForTokenLeaksWithSecrets(dir, SecretWatch{}, excludeBaseNames...)
}

// ScanDirForTokenLeaksWithSecrets scans regular files under dir for
// osmia_tok_, JWTHeaderCanary, and every raw JWT in watch.RawJWTs using
// bounded chunked reads across chunk boundaries.
func ScanDirForTokenLeaksWithSecrets(dir string, watch SecretWatch, excludeBaseNames ...string) ([]history.Violation, error) {
	excluded := make(map[string]bool, len(excludeBaseNames))
	for _, name := range excludeBaseNames {
		excluded[name] = true
	}
	rawNeedles := tokenNeedles(watch)
	type byteNeedle struct {
		bytes []byte
		label string
	}
	needles := make([]byteNeedle, len(rawNeedles))
	overlapLen := 0
	for i, n := range rawNeedles {
		b := []byte(n.needle)
		needles[i] = byteNeedle{bytes: b, label: n.label}
		if len(b)-1 > overlapLen {
			overlapLen = len(b) - 1
		}
	}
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
		foundLabel := ""
		for {
			n, rerr := f.Read(buf[carry:])
			chunk := buf[:carry+n]
			if n > 0 {
				for _, nd := range needles {
					if bytes.Contains(chunk, nd.bytes) {
						foundLabel = nd.label
						break
					}
				}
				if foundLabel != "" {
					break
				}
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
		if foundLabel != "" {
			rel, rerr := filepath.Rel(dir, path)
			if rerr != nil {
				rel = path
			}
			vs = append(vs, history.Violation{
				Check:     history.CheckNameOutput,
				Invariant: "EL-1",
				Message:   fmt.Sprintf("disk file %q holds %s", rel, foundLabel),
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
