package syntax

import (
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

func TestSplitScriptSplitsAtEachSemicolonOutsideQuotesAndComments(t *testing.T) {
	tests := []struct {
		text  string
		want  []string
		rest  string
		label string
	}{
		{label: "empty", text: "", want: nil, rest: ""},
		{label: "one statement", text: "SELECT 1;", want: []string{"SELECT 1"}, rest: ""},
		{label: "no last semicolon", text: "SELECT 1; SELECT 2", want: []string{"SELECT 1"}, rest: " SELECT 2"},
		{label: "string literal", text: "SELECT 'a;b'; SELECT 2;", want: []string{"SELECT 'a;b'", " SELECT 2"}, rest: ""},
		{label: "doubled quote", text: "SELECT 'it''s;'; x", want: []string{"SELECT 'it''s;'"}, rest: " x"},
		{label: "quoted name", text: `SELECT "a;b" FROM t;`, want: []string{`SELECT "a;b" FROM t`}, rest: ""},
		{label: "bytes literal", text: "SELECT x'3b';", want: []string{"SELECT x'3b'"}, rest: ""},
		{label: "line comment", text: "SELECT 1 -- a;b\n;", want: []string{"SELECT 1 -- a;b\n"}, rest: ""},
		{label: "block comment", text: "SELECT /* a; /* b; */ c; */ 1;", want: []string{"SELECT /* a; /* b; */ c; */ 1"}, rest: ""},
		{label: "blank statements", text: " ; -- c\n; /* d */ ;SELECT 1;", want: []string{"SELECT 1"}, rest: ""},
		{label: "open string", text: "SELECT 1; SELECT 'a;", want: []string{"SELECT 1"}, rest: " SELECT 'a;"},
		{label: "open quoted name", text: `SELECT "a;`, want: nil, rest: `SELECT "a;`},
		{label: "open comment", text: "SELECT 1; /* a;", want: []string{"SELECT 1"}, rest: " /* a;"},
	}
	for _, tt := range tests {
		got, rest := SplitScript(tt.text)
		if !slices.Equal(got, tt.want) || rest != tt.rest {
			t.Errorf("%s: SplitScript(%q) = %q, %q; want %q, %q", tt.label, tt.text, got, rest, tt.want, tt.rest)
		}
	}
}

func TestBlank(t *testing.T) {
	for text, want := range map[string]bool{
		"":              true,
		" \n\t":         true,
		"-- a\n/* b */": true,
		"/* open":       false,
		"x":             false,
	} {
		if got := Blank(text); got != want {
			t.Errorf("Blank(%q) = %t, want %t", text, got, want)
		}
	}
}

func TestParseTxControl(t *testing.T) {
	tests := []struct {
		sql  string
		want TxControl
	}{
		{"BEGIN", TxControl{Kind: statements.Begin}},
		{"begin;", TxControl{Kind: statements.Begin}},
		{"BEGIN FOR TENANT workspace_id 'tenant_42'", TxControl{Kind: statements.Begin, Tenant: &ForTenant{
			Type: &ObjectName{Name: &Ident{At: 17, Name: "workspace_id"}}, ID: "tenant_42",
		}}},
		{"Begin for tenant billing.\"ws\" 'it''s' ;", TxControl{Kind: statements.Begin, Tenant: &ForTenant{
			Type: &ObjectName{Schema: &Ident{At: 17, Name: "billing"}, Name: &Ident{At: 25, Name: "ws", Quoted: true}}, ID: "it's",
		}}},
		{"BEGIN FOR TENANT tenant 'a:b'", TxControl{Kind: statements.Begin, Tenant: &ForTenant{
			Type: &ObjectName{Name: &Ident{At: 17, Name: "tenant"}}, ID: "a:b",
		}}},
		{"BEGIN FOR TENANT 'tenant_1'", TxControl{Kind: statements.Begin, Tenant: &ForTenant{ID: "tenant_1"}}},
		{"BEGIN READ ONLY FOR TENANT 'a:b';", TxControl{Kind: statements.Begin, ReadOnly: true, Tenant: &ForTenant{ID: "a:b"}}},
		{"BEGIN CATALOG", TxControl{Kind: statements.Begin, Catalog: true}},
		{"begin catalog;", TxControl{Kind: statements.Begin, Catalog: true}},
		{"BEGIN READ ONLY", TxControl{Kind: statements.Begin, ReadOnly: true}},
		{"BEGIN read only FOR TENANT t 'a'", TxControl{Kind: statements.Begin, ReadOnly: true, Tenant: &ForTenant{
			Type: &ObjectName{Name: &Ident{At: 27, Name: "t"}}, ID: "a",
		}}},
		{"COMMIT", TxControl{Kind: statements.Commit}},
		{" -- c\nrollback", TxControl{Kind: statements.Rollback}},
	}
	for _, tt := range tests {
		got, ok, err := ParseTxControl(tt.sql)
		if !ok || err != nil || !reflect.DeepEqual(got, tt.want) {
			t.Errorf("ParseTxControl(%q) = %+v, %t, %v; want %+v", tt.sql, got, ok, err, tt.want)
		}
	}
	for _, sql := range []string{"SELECT 1", "BEGINNING", "\"BEGIN\"", ""} {
		if _, ok, err := ParseTxControl(sql); ok || err != nil {
			t.Errorf("ParseTxControl(%q) = %t, %v; want not a statement of the CLI", sql, ok, err)
		}
	}
	for sql, want := range map[string]int{
		"BEGIN FOR":                         9,
		"BEGIN FOR TENANT":                  16,
		"BEGIN FOR TENANT 'tenant_1' 'x'":   28,
		"BEGIN FOR TENANT ''":               17,
		"BEGIN READ ONLY FOR TENANT ''":     27,
		"BEGIN FOR TENANT org ''":           21,
		"BEGIN READ ONLY FOR TENANT a.b ''": 31,
		"BEGIN FOR TENANT tenant_1":         25,
		"BEGIN FOR TENANT a.b.c 'x'":        20,
		"BEGIN FOR TENANT a. 'x'":           20,
		"BEGIN FOR TENANT t tenant_1":       19,
		"BEGIN TRANSACTION":                 6,
		"COMMIT WORK":                       7,
		"ROLLBACK; SELECT 1":                10,
		"BEGIN FOR TENANT t 'a":             19,
		"BEGIN READ":                        10,
		"BEGIN READ WRITE":                  11,
		"BEGIN ONLY":                        6,
		"BEGIN CATALOG READ ONLY":           14,
		"BEGIN CATALOG FOR TENANT t 'a'":    14,
		"BEGIN FOR TENANT t 'a' READ ONLY":  23,
	} {
		_, ok, err := ParseTxControl(sql)
		if !ok || err == nil {
			t.Errorf("ParseTxControl(%q) = %t, %v; want an error", sql, ok, err)
			continue
		}
		if at, _ := err.Offset(); at != want {
			t.Errorf("ParseTxControl(%q) error at %d, want %d: %v", sql, at, want, err)
		}
	}
}

func TestParseObjectName(t *testing.T) {
	for text, want := range map[string]*ObjectName{
		"w":             {Name: &Ident{At: 0, Name: "w"}},
		"billing.ws":    {Schema: &Ident{At: 0, Name: "billing"}, Name: &Ident{At: 8, Name: "ws"}},
		` "a b" . "c" `: {Schema: &Ident{At: 1, Name: "a b", Quoted: true}, Name: &Ident{At: 9, Name: "c", Quoted: true}},
	} {
		got, err := ParseObjectName(text)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("ParseObjectName(%q) = %+v, %v; want %+v", text, got, err, want)
		}
	}
	for _, text := range []string{"", "a.b.c", "a.", ".a", "a b", "'a'", "a;", "SELECT", "a:b", `""`} {
		if got, err := ParseObjectName(text); err == nil {
			t.Errorf("ParseObjectName(%q) = %+v, want an error", text, got)
		}
	}
}
