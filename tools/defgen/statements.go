package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// statementIdents are the identifiers that the Go code of the list of the
// statements declares for itself, other than the constants of its enum. No
// statement can give one of them.
var statementIdents = []string{"Kind", "Class", "Rpc", "All"}

// statementNameRE matches the name of a statement: keywords in upper case,
// separated by one space, and a table function in lower case with "()". An
// underscore joins the words of one keyword, as in AUTO_INCREMENT.
var statementNameRE = regexp.MustCompile(`^[A-Z]+(_[A-Z]+)*( ([A-Z]+(_[A-Z]+)*|[a-z][a-z0-9]*(_[a-z0-9]+)*\(\)))*$`)

// statementList is the list of the statements that defgen has read and
// checked.
type statementList struct {
	path       string
	rpcs       []*enumText
	classes    []*statementClass
	statements []*statementDef
}

// statementClass is one class of statements.
type statementClass struct {
	name, title       string
	rpcs              []*enumText
	tenantID, explain bool
}

// statementDef is one kind of statement.
type statementDef struct {
	name, ident                                    string
	class                                          *statementClass
	matchedCount, changedCount, controlCount, rows string
}

// readStatements reads and checks the list of the statements in the .txtpb
// file at p of root.
func readStatements(root fs.FS, p string, files *protoregistry.Files) (source, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, err
	}
	l := &statementList{path: p}
	if err := l.read(data, md); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return l, nil
}

// read reads the classes and the statements of data, a message of md.
func (l *statementList) read(data []byte, md protoreflect.MessageDescriptor) error {
	lf, err := checkFields(md,
		fieldSpec{"repeated StatementClass classes", "classes", protoreflect.MessageKind, true},
		fieldSpec{"repeated Statement statements", "statements", protoreflect.MessageKind, true},
		retiredSpec,
	)
	if err != nil {
		return err
	}
	cf, err := checkFields(lf[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string title", "title", protoreflect.StringKind, false},
		fieldSpec{"repeated Rpc rpcs", "rpcs", protoreflect.EnumKind, true},
		fieldSpec{"bool tenant_id", "tenant_id", protoreflect.BoolKind, false},
		fieldSpec{"bool explain", "explain", protoreflect.BoolKind, false},
	)
	if err != nil {
		return err
	}
	sf, err := checkFields(lf[1].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string class", "class", protoreflect.StringKind, false},
		fieldSpec{"StatementResult result", "result", protoreflect.MessageKind, false},
	)
	if err != nil {
		return err
	}
	rf, err := checkFields(sf[2].Message(),
		fieldSpec{"string matched_count", "matched_count", protoreflect.StringKind, false},
		fieldSpec{"string changed_count", "changed_count", protoreflect.StringKind, false},
		fieldSpec{"string control_count", "control_count", protoreflect.StringKind, false},
		fieldSpec{"string rows", "rows", protoreflect.StringKind, false},
	)
	if err != nil {
		return err
	}
	if l.rpcs, err = readEnumTexts(cf[2].Enum()); err != nil {
		return err
	}
	msg, err := unmarshal(l.path, md, data)
	if err != nil {
		return err
	}
	classes := msg.Get(lf[0]).List()
	for i := range classes.Len() {
		c, err := l.readClass(classes.Get(i).Message(), cf)
		if err != nil {
			return fmt.Errorf("class %d: %w", i+1, err)
		}
		l.classes = append(l.classes, c)
	}
	statements := msg.Get(lf[1]).List()
	for i := range statements.Len() {
		s, err := l.readStatement(statements.Get(i).Message(), sf, rf)
		if err != nil {
			return fmt.Errorf("statement %d: %w", i+1, err)
		}
		l.statements = append(l.statements, s)
	}
	for _, c := range l.classes {
		if !slices.ContainsFunc(l.statements, func(s *statementDef) bool { return s.class == c }) {
			return fmt.Errorf("the class %s has no statement; give it a statement, or remove it", c.name)
		}
	}
	return l.checkIdents()
}

// readClass reads and checks one class. f holds the fields of the message
// of a class.
func (l *statementList) readClass(m protoreflect.Message, f []protoreflect.FieldDescriptor) (*statementClass, error) {
	c := &statementClass{
		name:     m.Get(f[0]).String(),
		title:    m.Get(f[1]).String(),
		tenantID: m.Get(f[3]).Bool(),
		explain:  m.Get(f[4]).Bool(),
	}
	switch {
	case !functionNameRE.MatchString(c.name):
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", c.name)
	case slices.ContainsFunc(l.classes, func(o *statementClass) bool { return o.name == c.name }):
		return nil, fmt.Errorf("the name %q is not unique", c.name)
	case c.title == "":
		return nil, fmt.Errorf("%s has no title; give the name of the class in the tables", c.name)
	}
	if err := checkTexts(c.name, c.title); err != nil {
		return nil, err
	}
	rpcs := m.Get(f[2]).List()
	for i := range rpcs.Len() {
		r := byNumber(l.rpcs, rpcs.Get(i).Enum())
		switch {
		case r == nil:
			return nil, fmt.Errorf("%s: RPC %d is not set, or has the zero value of the enum %s", c.name, i+1, f[2].Enum().FullName())
		case slices.Contains(c.rpcs, r):
			return nil, fmt.Errorf("%s: the RPC %s is not unique", c.name, r.name)
		}
		c.rpcs = append(c.rpcs, r)
	}
	return c, nil
}

// readStatement reads and checks one statement. sf holds the fields of the
// message of a statement, and rf those of its result.
func (l *statementList) readStatement(m protoreflect.Message, sf, rf []protoreflect.FieldDescriptor) (*statementDef, error) {
	s := &statementDef{name: m.Get(sf[0]).String()}
	if !statementNameRE.MatchString(s.name) {
		return nil, fmt.Errorf("the name %q must be keywords in upper case with one space between them, and a table function in lower case with \"()\"", s.name)
	}
	if slices.ContainsFunc(l.statements, func(o *statementDef) bool { return o.name == s.name }) {
		return nil, fmt.Errorf("the name %q is not unique", s.name)
	}
	s.ident = statementIdent(s.name)
	class := m.Get(sf[1]).String()
	i := slices.IndexFunc(l.classes, func(c *statementClass) bool { return c.name == class })
	if i < 0 {
		return nil, fmt.Errorf("%s has the class %q, which is not a class of the list", s.name, class)
	}
	s.class = l.classes[i]
	if !m.Has(sf[2]) {
		return nil, fmt.Errorf("%s has no result; give what it returns, or \"result {}\" when it returns neither a count nor rows", s.name)
	}
	r := m.Get(sf[2]).Message()
	s.matchedCount = r.Get(rf[0]).String()
	s.changedCount = r.Get(rf[1]).String()
	s.controlCount = r.Get(rf[2]).String()
	s.rows = r.Get(rf[3]).String()
	if s.controlCount != "" && s.class.name != "control" {
		return nil, fmt.Errorf("%s has control_count, which only statements of the class control can have", s.name)
	}
	sendsStep := slices.ContainsFunc(s.class.rpcs, func(r *enumText) bool {
		return r.name == "RPC_EXECUTE_TX" || r.name == "RPC_TRANSACTION"
	})
	if (s.matchedCount != "" || s.changedCount != "") && !sendsStep {
		return nil, fmt.Errorf("%s has matched_count or changed_count, which only statements of classes that return StepResult can have", s.name)
	}
	return s, checkTexts(s.name, s.matchedCount, s.changedCount, s.controlCount, s.rows)
}

// statementIdent returns the Go identifier of the statement with the name:
// each word, and each part of a word between "_", with an upper case first
// letter, as in DeleteFromDeadLetters.
func statementIdent(name string) string {
	var b strings.Builder
	for part := range strings.FieldsFuncSeq(name, func(r rune) bool { return r == ' ' || r == '_' || r == '(' || r == ')' }) {
		lower := strings.ToLower(part)
		b.WriteString(strings.ToUpper(lower[:1]) + lower[1:])
	}
	return b.String()
}

// checkIdents checks that the statements give distinct Go identifiers, and
// that no statement gives an identifier of the Go code of the list.
func (l *statementList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range append(slices.Clone(statementIdents), l.tokens().reserved()...) {
		idents[id] = "the Go code of the list"
	}
	for _, r := range l.rpcs {
		idents[r.ident] = "the value " + r.name
	}
	for _, s := range l.statements {
		if other, ok := idents[s.ident]; ok {
			return fmt.Errorf("the statement %s gives the Go identifier %s, which %s also gives", s.name, s.ident, other)
		}
		idents[s.ident] = "the statement " + s.name
	}
	return nil
}

// tokens returns the Go code of the list that every list of tokens has.
func (l *statementList) tokens() tokenTable {
	t := tokenTable{
		names: defaultTableNames, token: "Kind", recv: "k", item: "kind", items: "kinds",
		entries: "kindTable", entry: "kindEntry", identName: "name", identDoc: "the name of the kind, as Name returns it",
	}
	for _, s := range l.statements {
		t.idents = append(t.idents, s.ident)
	}
	return t
}

// goFiles returns the Go package of the list.
func (l *statementList) goFiles() (outputs, error) {
	var b bytes.Buffer
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	p("// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", l.path)
	p(`// Package statements holds the kinds of statements of SQL, and the classes
// that decide which RPCs send them.
//
// The struct Cases has one field for each kind. The code that handles the
// statements gives a value for each field, so that it decides how to handle
// each kind: exhaustruct fails on a literal that leaves out a kind.
package statements

import "slices"

`)
	writeGoEnum(&b, "Rpc", "Rpc is one way to send a statement to the server.", l.rpcs)
	p("// Text returns the name of the RPCs of the value in a message, such as\n// %q, or \"\" for a number that is not a value.\nfunc (v Rpc) Text() string {\n\tswitch v {\n", l.rpcs[0].text)
	for _, r := range l.rpcs {
		p("\tcase %s:\n\t\treturn %s\n", r.ident, strconv.Quote(r.text))
	}
	p("\t}\n\treturn \"\"\n}\n\n")
	p(`// Kind is one kind of statement. Code outside this package can make only the
// zero value, which is not a kind of the list.
type Kind struct {
	i int
}

// Name returns the keywords that begin a statement of the kind, such as
// "DROP TABLE".
func (k Kind) Name() string { return kindTable[k.i].name }

// String returns the name of the kind.
func (k Kind) String() string { return kindTable[k.i].name }

// Class returns the class of the kind.
func (k Kind) Class() Class { return kindTable[k.i].class }

// HasMatchedCount reports whether a statement of the kind can have a
// matched_count in StepResult.
func (k Kind) HasMatchedCount() bool { return kindTable[k.i].hasMatchedCount }

// HasChangedCount reports whether a statement of the kind can have a
// changed_count in StepResult.
func (k Kind) HasChangedCount() bool { return kindTable[k.i].hasChangedCount }

// HasControlCount reports whether a control statement of the kind returns a
// count in ControlResponse.count.
func (k Kind) HasControlCount() bool { return kindTable[k.i].hasControlCount }

// Class is a class of statements. It decides which RPCs can send the
// statements, whether a request with a tenant ID can send them, and whether
// EXPLAIN takes them.
type Class struct {
	i int
}

// Title returns the name of the class in a message, such as "Table DML".
func (c Class) Title() string { return classTable[c.i].title }

// IdentName returns the name of the class, as Title returns it.
// An error or a log line names the class with it.
func (c Class) IdentName() string { return classTable[c.i].title }

// Rpcs returns the RPCs that can send the statements of the class.
func (c Class) Rpcs() []Rpc { return slices.Clone(classTable[c.i].rpcs) }

// Sends reports whether the RPC r can send the statements of the class.
func (c Class) Sends(r Rpc) bool { return slices.Contains(classTable[c.i].rpcs, r) }

// TenantID reports whether a request with a tenant ID can send the
// statements of the class.
func (c Class) TenantID() bool { return classTable[c.i].tenantID }

// Explain reports whether EXPLAIN takes the statements of the class.
func (c Class) Explain() bool { return classTable[c.i].explain }

`)
	p("// All returns every kind, in the order of the list.\nfunc All() []Kind {\n\treturn []Kind{")
	for i, s := range l.statements {
		if i > 0 {
			p(", ")
		}
		p("%s", s.ident)
	}
	p("}\n}\n\n// The kinds of the list, in the order of the list.\nvar (\n")
	for i, s := range l.statements {
		p("\t%s = Kind{%d} // %s\n", s.ident, i+1, s.name)
	}
	p(")\n\n")
	p(`type kindEntry struct {
	name            string
	class           Class
	hasMatchedCount bool
	hasChangedCount bool
	hasControlCount bool
}

type classEntry struct {
	title             string
	rpcs              []Rpc
	tenantID, explain bool
}

`)
	p("// kindTable holds the kinds. Its first entry is the zero value of Kind.\nvar kindTable = [...]kindEntry{\n\t{},\n")
	for _, s := range l.statements {
		p("\t{name: %s, class: Class{%d}, hasMatchedCount: %t, hasChangedCount: %t, hasControlCount: %t},\n",
			strconv.Quote(s.name), slices.Index(l.classes, s.class)+1, s.matchedCount != "", s.changedCount != "", s.controlCount != "")
	}
	p("}\n\n// classTable holds the classes. Its first entry is the zero value of Class.\nvar classTable = [...]classEntry{\n\t{},\n")
	for _, c := range l.classes {
		rpcs := make([]string, len(c.rpcs))
		for i, r := range c.rpcs {
			rpcs[i] = r.ident
		}
		p("\t{title: %s, rpcs: []Rpc{%s}, tenantID: %t, explain: %t}, // %s\n", strconv.Quote(c.title), strings.Join(rpcs, ", "), c.tenantID, c.explain, c.name)
	}
	p("}\n\n")
	l.tokens().write(&b)
	src, err := formatGo(l.path, b.Bytes())
	if err != nil {
		return nil, err
	}
	return outputs{path.Join(listGoDir, "statements", "zz_generated.go"): src}, nil
}
