package harness

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// CheckOutputLeaks checks EL-1 on the errors of ops and on the server log
// lines lines: no value that a secret or the data of the load holds appears
// in an error or a log line. The values are each page_token that the
// history sent or got, each receipt that it sent or got, and the markers
// pageTokenMarker, markerReceipt, and markerEventName, with which each name
// of an event of the load begins.
func CheckOutputLeaks(ops []Op, lines []LogLine) []Violation {
	values := map[string]string{pageTokenMarker: "a page_token", markerReceipt: "a receipt", markerEventName: "a name of an event"}
	keep := func(v, what string) {
		if v != "" {
			values[v] = what
		}
	}
	for _, op := range ops {
		if op.Request != nil {
			for _, st := range op.Request.Steps {
				keep(st.PageToken, "a page_token")
				if strings.HasPrefix(st.SQL, "CANCEL ") {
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
			col := slices.IndexFunc(sr.Columns, func(c Column) bool { return c.Name == "receipt" })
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
	for idx, l := range lines {
		if what, ok := leak(l.Text); ok {
			vs = append(vs, Violation{Check: CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the server log line %d (event %q) holds %s", idx, l.Event, what)})
		}
	}
	return vs
}
