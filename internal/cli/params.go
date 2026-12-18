package cli

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
)

// param is a named parameter of osmia sql: the text of its value as the
// person wrote it, and the value.
type param struct {
	text  string
	value *osmiav1.Value
}

// params are the named parameters of a session, by their names without '$'.
// The session sends with each statement the parameters that the statement
// names, and no other: the server refuses a parameter that the statement
// does not name.
type params map[string]param

// parseParamFlags reads the values of -p and --param, each <name>=<expr>. The
// first '=' ends the name. An error never holds the text of a value.
func parseParamFlags(args []string) (params, error) {
	ps := params{}
	for i, arg := range args {
		name, text, ok := strings.Cut(arg, "=")
		if !ok {
			return nil, usagef("the value %d of -p and --param has no '='; write <name>=<expr>", i+1)
		}
		if err := checkParamName(name); err != nil {
			return nil, usagef("the value %d of -p and --param: %v", i+1, err)
		}
		if _, dup := ps[name]; dup {
			return nil, usagef("the parameter %s is given more than once with -p or --param", name)
		}
		v, err := paramValue(text)
		if err != nil {
			return nil, usagef("the value of the parameter %s of -p or --param: %v", name, err)
		}
		ps[name] = param{text: text, value: v}
	}
	return ps, nil
}

// checkParamName checks the name of a parameter, which a person writes
// without its '$'.
func checkParamName(name string) error {
	if strings.HasPrefix(name, "$") {
		return errors.New("the name of a parameter is written without its leading $")
	}
	return types.CheckName("parameter", name)
}

// paramValue returns the value of the constant text, as bind.Constant reads
// it. The error gives the offset in text, and never the text.
func paramValue(text string) (*osmiav1.Value, error) {
	e, perr := syntax.ParseExpression(text)
	if perr != nil {
		if off, ok := perr.Offset(); ok {
			return nil, fmt.Errorf("%s at the offset %d: %s", perr.Reason().Reason(), off, perr.Error())
		}
		return nil, fmt.Errorf("%s: %s", perr.Reason().Reason(), perr.Error())
	}
	v, t, err := bind.Constant(e)
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		if off, ok := de.Value(reasons.MetadataSqlOffset); ok {
			return nil, fmt.Errorf("%s at the offset %s: %s", de.Reason().Reason(), off, de.Error())
		}
		return nil, fmt.Errorf("%s: %s", de.Reason().Reason(), de.Error())
	}
	if err != nil {
		return nil, err
	}
	return wirevalue.Encode(v, t), nil
}

// paramsOf returns the parameters of the session that the statement sql
// names, as the params of its request, or nil when it names none.
// syntax.ScanParamNames finds the names, also in a statement that does not
// parse, which the server then refuses for its syntax.
func (s *session) paramsOf(sql string) map[string]*osmiav1.Value {
	if len(s.params) == 0 {
		return nil
	}
	var out map[string]*osmiav1.Value
	for _, name := range syntax.ScanParamNames(sql) {
		if p, ok := s.params[name]; ok {
			if out == nil {
				out = map[string]*osmiav1.Value{}
			}
			out[name] = p.value
		}
	}
	return out
}

// unusedParams returns the names of the parameters of ps that no statement
// of statements names, in the order of the names. It returns none when a
// statement does not parse, so that the server reports its syntax error.
func unusedParams(ps params, statements []string) []string {
	if len(ps) == 0 {
		return nil
	}
	used := map[string]bool{}
	for _, sql := range statements {
		if !parses(sql) {
			return nil
		}
		for _, name := range syntax.ScanParamNames(sql) {
			used[name] = true
		}
	}
	var unused []string
	for _, name := range slices.Sorted(maps.Keys(ps)) {
		if !used[name] {
			unused = append(unused, name)
		}
	}
	return unused
}

// parses says whether the statement sql parses: as BEGIN, COMMIT, or
// ROLLBACK, or as a statement that the server takes.
func parses(sql string) bool {
	if _, ok, err := syntax.ParseTxControl(sql); ok {
		return err == nil
	}
	_, err := syntax.Parse(sql)
	return err == nil
}

// isCommand says whether line, a line of the interactive mode between two
// statements, is a command of osmia sql: a line that begins with '\'. No
// statement begins with '\'.
func isCommand(line string) bool {
	return strings.HasPrefix(strings.TrimLeft(line, " \t"), `\`)
}

// runCommand runs line, a command of the interactive mode:
//
//   - \param <name> <expr> sets the parameter $<name> to the constant
//     <expr>, as -p does. A ';' after <expr> ends it.
//   - \unset <name> removes the parameter $<name>, and \unset * removes
//     every parameter.
//   - \params writes the parameters, with the text of their values, to
//     errOut.
//
// The failure of a command is a *statementError, and does not end the
// session. Its error never holds the text of a value.
func (s *session) runCommand(line string) error {
	word, rest := cutSpace(strings.TrimSpace(line))
	switch word {
	case `\param`:
		name, text := cutSpace(rest)
		if name == "" || syntax.Blank(text) {
			return &statementError{err: errors.New(`\param takes the name of a parameter and its value: \param <name> <expr>`)}
		}
		if err := checkParamName(name); err != nil {
			return &statementError{err: fmt.Errorf(`\param: %w`, err)}
		}
		text, err := oneExpression(text)
		if err != nil {
			return &statementError{err: fmt.Errorf(`\param %s: %w`, name, err)}
		}
		v, err := paramValue(text)
		if err != nil {
			return &statementError{err: fmt.Errorf(`\param %s: %w`, name, err)}
		}
		if s.params == nil {
			s.params = params{}
		}
		s.params[name] = param{text: text, value: v}
		return nil
	case `\unset`:
		if rest == "*" {
			clear(s.params)
			return nil
		}
		if err := checkParamName(rest); err != nil {
			return &statementError{err: fmt.Errorf(`\unset takes the name of a parameter, or *: %w`, err)}
		}
		if _, ok := s.params[rest]; !ok {
			return &statementError{err: fmt.Errorf(`\unset: the parameter %s is not set`, rest)}
		}
		delete(s.params, rest)
		return nil
	case `\params`:
		if rest != "" {
			return &statementError{err: errors.New(`\params takes no argument`)}
		}
		return s.writeParams()
	}
	return &statementError{err: errors.New(`a line that begins with '\' is a command, and the commands are \param <name> <expr>, \unset <name>, \unset *, and \params`)}
}

// writeParams writes the parameters of the session to errOut, one in each
// line, in the order of their names.
func (s *session) writeParams() error {
	if len(s.params) == 0 {
		_, err := io.WriteString(s.errOut, "no parameter is set\n")
		return err
	}
	var b strings.Builder
	for _, name := range slices.Sorted(maps.Keys(s.params)) {
		fmt.Fprintf(&b, "$%s = %s\n", name, s.params[name].text)
	}
	_, err := io.WriteString(s.errOut, b.String())
	return err
}

// oneExpression returns the expression of text, the value of \param,
// without the ';' that can end it. A ';' ends the expression only outside a
// literal, a quoted name, and a comment, where it is a token of its own.
// Only one ';' can follow the expression, and only white space and comments
// can follow that ';'. A ';' before the expression is an error.
//
// SplitScript drops the text between two ';' that holds no statement. The
// text has no such ';' only when it is the expression, its ';', and rest,
// with no character between them.
func oneExpression(text string) (string, error) {
	exprs, rest := syntax.SplitScript(text)
	switch {
	case len(exprs) == 0 && rest == text:
		return strings.TrimSpace(rest), nil
	case len(exprs) == 1 && text == exprs[0]+";"+rest && syntax.Blank(rest):
		return strings.TrimSpace(exprs[0]), nil
	}
	return "", errors.New("the value is not one expression with at most one ';' after it")
}

// cutSpace returns the first word of s, and the text after it without the
// white space around it.
func cutSpace(s string) (word, rest string) {
	i := strings.IndexAny(s, " \t")
	if i < 0 {
		return s, ""
	}
	return s[:i], strings.TrimSpace(s[i:])
}
