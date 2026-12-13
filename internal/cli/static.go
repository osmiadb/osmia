package cli

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// checkStatic returns the first error of the statement parsed, whose text
// is sql, that no catalog decides: a built-in type that breaks the rules of
// the types, such as DECIMAL(100, 2), and a name of a table or of a column
// of CREATE TABLE that breaks the rule of the names. It checks a type with
// the rules that the server checks. A named type, and a type that holds one,
// depend on the catalog: checkStatic checks only the built-in types inside
// it.
func checkStatic(sql string, parsed *syntax.Parsed) error {
	if ct, ok := parsed.Statement.(*syntax.CreateTable); ok {
		if err := types.CheckName("table", ct.Name.Name.Name); err != nil {
			return staticError(err)
		}
		for _, c := range ct.Columns {
			if err := types.CheckName("column", c.Name.Name); err != nil {
				return staticError(err)
			}
		}
	}
	var err error
	eachType(reflect.ValueOf(parsed.Statement), func(st *syntax.Type) bool {
		err = checkType(sql, st)
		return err == nil
	})
	return err
}

// checkType checks the type st, which the statement sql writes at st.At,
// as checkStatic does.
func checkType(sql string, st *syntax.Type) error {
	if !hasNamed(st) {
		if _, err := bind.ParseType(typeText(sql, st.At)); err != nil {
			return staticError(err)
		}
		return nil
	}
	for _, inner := range []*syntax.Type{st.Elem, st.Key} {
		if inner != nil {
			if err := checkType(sql, inner); err != nil {
				return err
			}
		}
	}
	for _, f := range st.Fields {
		if err := checkType(sql, f.Type); err != nil {
			return err
		}
	}
	return nil
}

// hasNamed reports whether st is a named type or holds one.
func hasNamed(st *syntax.Type) bool {
	if st == nil {
		return false
	}
	if st.Kind == syntax.TypeNamed || hasNamed(st.Elem) || hasNamed(st.Key) {
		return true
	}
	for _, f := range st.Fields {
		if hasNamed(f.Type) {
			return true
		}
	}
	return false
}

// typeText returns the text of the type that starts at the offset at of
// sql: its name, and its arguments in parentheses when it has them.
func typeText(sql string, at int) string {
	i := at
	for i < len(sql) && isNameByte(sql[i]) {
		i++
	}
	j := i
	for j < len(sql) && (sql[j] == ' ' || sql[j] == '\t' || sql[j] == '\n' || sql[j] == '\r') {
		j++
	}
	if j >= len(sql) || sql[j] != '(' {
		return sql[at:i]
	}
	depth := 0
	for ; j < len(sql); j++ {
		switch sql[j] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return sql[at : j+1]
			}
		case '\'', '"':
			q := sql[j]
			for j++; j < len(sql) && sql[j] != q; j++ {
			}
		}
	}
	return sql[at:]
}

func isNameByte(c byte) bool {
	return c == '_' || '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// eachType calls fn with each type that the node v of a statement writes,
// and not with the types inside a type, until fn returns false. It reports
// whether fn returned true for each.
func eachType(v reflect.Value, fn func(*syntax.Type) bool) bool {
	// The other kinds hold no node of a statement.
	//exhaustive:ignore
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return true
		}
		if v.CanInterface() {
			if st, ok := v.Interface().(*syntax.Type); ok {
				return fn(st)
			}
		}
		return eachType(v.Elem(), fn)
	case reflect.Struct:
		for i := range v.NumField() {
			if !eachType(v.Field(i), fn) {
				return false
			}
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			if !eachType(v.Index(i), fn) {
				return false
			}
		}
	}
	return true
}

// staticError returns err of a check of checkStatic with its reason, as
// the session shows the errors of the server.
func staticError(err error) error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return fmt.Errorf("%s: %w", e.Reason().Reason(), err)
	}
	return err
}
