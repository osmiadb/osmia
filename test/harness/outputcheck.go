package harness

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// CheckOutputLeaks checks EL-1 on the errors of ops, on the RowErrors of
// their results, and on the server log lines lines: no value that a secret
// or the data of the load holds appears in an error, a RowError, or a log
// line. The values are each page_token that the
// history sent or got, each receipt that it sent or got, and the markers
// pageTokenMarker, markerReceipt, markerEventName, with which each name of
// an event of the load begins, switchLabelMarker, the label of ORDER BY
// SWITCH that no branch has, and fingerprintMarker, with which each
// idempotency_fingerprint begins. An idempotency_fingerprint is bytes, so
// the checks also look for the hex and the standard base64 of each, and of
// fingerprintMarker.
func CheckOutputLeaks(ops []Op, lines []LogLine) []Violation {
	return checkOutputLeaks(ops, nil, lines)
}

// checkOutputLeaks checks EL-1 as CheckOutputLeaks does, also on the errors
// of the lone settlements of the record of the Consumers consumes, with the receipts
// of its deliveries.
func checkOutputLeaks(ops []Op, consumes []ConsumeRecord, lines []LogLine) []Violation {
	values := map[string]string{pageTokenMarker: "a page_token", markerReceipt: "a receipt", markerEventName: "a name of an event", switchLabelMarker: "a label of ORDER BY SWITCH", fingerprintMarker: "an idempotency_fingerprint"}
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
	keepBytes(fingerprintMarker)
	for _, rc := range consumes {
		if rc.Delivery != nil {
			keep(rc.Delivery.Receipt, "a receipt")
		}
	}
	for _, op := range ops {
		if op.Request != nil {
			keepBytes(op.Request.Fingerprint)
			for _, s := range op.Request.Settlements {
				keep(s.Receipt, "a receipt")
			}
			for _, st := range op.Request.Steps {
				keep(st.PageToken, "a page_token")
				if strings.HasPrefix(st.SQL, "CANCEL ") || strings.HasPrefix(st.SQL, "ACK ") || strings.HasPrefix(st.SQL, "NAK ") || strings.HasPrefix(st.SQL, "DEFER ") || strings.HasPrefix(st.SQL, "TERM ") {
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
			col := slices.IndexFunc(sr.Columns, func(c Column) bool { return c.Name == "_receipt" })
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
	var vs []Violation
	for _, op := range ops {
		if op.Error == "" {
			continue
		}
		if what, ok := leak(op.Error); ok {
			vs = append(vs, Violation{Check: CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the error of operation %d holds %s", op.ID, what)})
		}
	}
	for _, rc := range consumes {
		if rc.Settle == nil || rc.Settle.Error == "" {
			continue
		}
		if what, ok := leak(rc.Settle.Error); ok {
			vs = append(vs, Violation{Check: CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the error of the lone settlement of record %d of the Consumers holds %s", rc.Index, what)})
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
						vs = append(vs, Violation{Check: CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the RowError of the input row %d of the statement %d of operation %d holds %s", re.RowIndex, j, op.ID, what)})
						break
					}
				}
			}
		}
	}
	for idx, l := range lines {
		if what, ok := leak(l.Text); ok {
			vs = append(vs, Violation{Check: CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the server log line %d (event %q) holds %s", idx, l.Event, what)})
		}
	}
	return vs
}
