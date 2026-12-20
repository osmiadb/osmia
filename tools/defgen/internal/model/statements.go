package model

import (
	"fmt"
	"io/fs"
	"regexp"
	"slices"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// StatementsPath is the repository-relative path of the statements list.
const StatementsPath = "defs/statements.txtpb"

var (
	statementIdents = []string{"Kind", "Class", "Rpc", "All"}
	statementNameRE = regexp.MustCompile(`^[A-Z]+(_[A-Z]+)*( ([A-Z]+(_[A-Z]+)*|[a-z][a-z0-9]*(_[a-z0-9]+)*\(\)))*$`)
)

// StatementList is the validated list of SQL statements and classes.
type StatementList struct {
	path       string
	rpcs       []EnumText
	classes    []*StatementClass
	statements []*StatementDef
}

// Path returns the slash-separated path of defs/statements.txtpb.
func (l *StatementList) Path() string { return l.path }

// RPCs returns a copy of the Rpc enum values.
func (l *StatementList) RPCs() []EnumText { return cloneEnumTexts(l.rpcs) }

// Classes returns a copy of the statement classes.
func (l *StatementList) Classes() []*StatementClass { return slices.Clone(l.classes) }

// Statements returns a copy of the statement definitions.
func (l *StatementList) Statements() []*StatementDef { return slices.Clone(l.statements) }

// StatementClass is one validated class of SQL statements.
type StatementClass struct {
	name     string
	title    string
	rpcs     []EnumText
	tenantID bool
	explain  bool
}

// Name returns the lowercase class name.
func (c *StatementClass) Name() string { return c.name }

// Title returns the display title of the class.
func (c *StatementClass) Title() string { return c.title }

// RPCs returns a copy of the RPCs that can send statements of this class.
func (c *StatementClass) RPCs() []EnumText { return cloneEnumTexts(c.rpcs) }

// TenantID reports whether requests carrying a tenant ID may send this class.
func (c *StatementClass) TenantID() bool { return c.tenantID }

// Explain reports whether EXPLAIN accepts statements of this class.
func (c *StatementClass) Explain() bool { return c.explain }

// StatementDef is one validated kind of SQL statement.
type StatementDef struct {
	name         string
	ident        string
	classIndex   int
	class        *StatementClass
	matchedCount string
	changedCount string
	controlCount string
	rows         string
}

// Name returns the statement keyword prefix.
func (s *StatementDef) Name() string { return s.name }

// Ident returns the generated Go identifier of the statement.
func (s *StatementDef) Ident() string { return s.ident }

// ClassIndex returns the 1-based index of the statement's class.
func (s *StatementDef) ClassIndex() int { return s.classIndex }

// Class returns the statement's class.
func (s *StatementDef) Class() *StatementClass { return s.class }

// HasMatchedCount reports whether the statement defines a matched_count description.
func (s *StatementDef) HasMatchedCount() bool { return s.matchedCount != "" }

// HasChangedCount reports whether the statement defines a changed_count description.
func (s *StatementDef) HasChangedCount() bool { return s.changedCount != "" }

// HasControlCount reports whether the statement defines a control_count description.
func (s *StatementDef) HasControlCount() bool { return s.controlCount != "" }

func readStatements(root fs.FS, p string, files *protoregistry.Files) (*StatementList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	l := &StatementList{path: p}
	msg, err := l.read(data, md)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func (l *StatementList) read(data []byte, md protoreflect.MessageDescriptor) (protoreflect.Message, error) {
	lf, err := checkFields(md,
		fieldSpec{"repeated StatementClass classes", "classes", protoreflect.MessageKind, true},
		fieldSpec{"repeated Statement statements", "statements", protoreflect.MessageKind, true},
		retiredSpec,
	)
	if err != nil {
		return nil, err
	}
	cf, err := checkFields(lf[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string title", "title", protoreflect.StringKind, false},
		fieldSpec{"repeated Rpc rpcs", "rpcs", protoreflect.EnumKind, true},
		fieldSpec{"bool tenant_id", "tenant_id", protoreflect.BoolKind, false},
		fieldSpec{"bool explain", "explain", protoreflect.BoolKind, false},
	)
	if err != nil {
		return nil, err
	}
	sf, err := checkFields(lf[1].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string class", "class", protoreflect.StringKind, false},
		fieldSpec{"StatementResult result", "result", protoreflect.MessageKind, false},
	)
	if err != nil {
		return nil, err
	}
	rf, err := checkFields(sf[2].Message(),
		fieldSpec{"string matched_count", "matched_count", protoreflect.StringKind, false},
		fieldSpec{"string changed_count", "changed_count", protoreflect.StringKind, false},
		fieldSpec{"string control_count", "control_count", protoreflect.StringKind, false},
		fieldSpec{"string rows", "rows", protoreflect.StringKind, false},
	)
	if err != nil {
		return nil, err
	}
	if l.rpcs, err = readEnumTexts(cf[2].Enum()); err != nil {
		return nil, err
	}
	msg, err := unmarshal(l.path, md, data)
	if err != nil {
		return nil, err
	}
	classes := msg.Get(lf[0]).List()
	for i := range classes.Len() {
		c, err := l.readClass(classes.Get(i).Message(), cf)
		if err != nil {
			return nil, fmt.Errorf("class %d: %w", i+1, err)
		}
		l.classes = append(l.classes, c)
	}
	statements := msg.Get(lf[1]).List()
	for i := range statements.Len() {
		s, err := l.readStatement(statements.Get(i).Message(), sf, rf)
		if err != nil {
			return nil, fmt.Errorf("statement %d: %w", i+1, err)
		}
		l.statements = append(l.statements, s)
	}
	for _, c := range l.classes {
		if !slices.ContainsFunc(l.statements, func(s *StatementDef) bool { return s.class == c }) {
			return nil, fmt.Errorf("the class %s has no statement; give it a statement, or remove it", c.name)
		}
	}
	if err := l.checkIdents(); err != nil {
		return nil, err
	}
	return msg, nil
}

func (l *StatementList) readClass(m protoreflect.Message, f []protoreflect.FieldDescriptor) (*StatementClass, error) {
	c := &StatementClass{
		name:     m.Get(f[0]).String(),
		title:    m.Get(f[1]).String(),
		tenantID: m.Get(f[3]).Bool(),
		explain:  m.Get(f[4]).Bool(),
	}
	switch {
	case !functionNameRE.MatchString(c.name):
		return nil, fmt.Errorf("the name %q must be lower case letters and digits, with one \"_\" between the words", c.name)
	case slices.ContainsFunc(l.classes, func(o *StatementClass) bool { return o.name == c.name }):
		return nil, fmt.Errorf("the name %q is not unique", c.name)
	case c.title == "":
		return nil, fmt.Errorf("%s has no title; give the name of the class in the tables", c.name)
	}
	if err := checkTexts(c.name, c.title); err != nil {
		return nil, err
	}
	rpcs := m.Get(f[2]).List()
	for i := range rpcs.Len() {
		r, ok := byEnumNumber(l.rpcs, rpcs.Get(i).Enum())
		switch {
		case !ok:
			return nil, fmt.Errorf("%s: RPC %d is not set, or has the zero value of the enum %s", c.name, i+1, f[2].Enum().FullName())
		case slices.ContainsFunc(c.rpcs, func(o EnumText) bool { return o.name == r.name }):
			return nil, fmt.Errorf("%s: the RPC %s is not unique", c.name, r.name)
		}
		c.rpcs = append(c.rpcs, r)
	}
	return c, nil
}

func (l *StatementList) readStatement(m protoreflect.Message, sf, rf []protoreflect.FieldDescriptor) (*StatementDef, error) {
	s := &StatementDef{name: m.Get(sf[0]).String()}
	if !statementNameRE.MatchString(s.name) {
		return nil, fmt.Errorf("the name %q must be keywords in upper case with one space between them, and a table function in lower case with \"()\"", s.name)
	}
	if slices.ContainsFunc(l.statements, func(o *StatementDef) bool { return o.name == s.name }) {
		return nil, fmt.Errorf("the name %q is not unique", s.name)
	}
	s.ident = StatementIdent(s.name)
	class := m.Get(sf[1]).String()
	i := slices.IndexFunc(l.classes, func(c *StatementClass) bool { return c.name == class })
	if i < 0 {
		return nil, fmt.Errorf("%s has the class %q, which is not a class of the list", s.name, class)
	}
	s.classIndex = i + 1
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
	sendsStep := slices.ContainsFunc(s.class.rpcs, func(r EnumText) bool {
		return r.name == "RPC_EXECUTE_TX" || r.name == "RPC_TRANSACTION"
	})
	if (s.matchedCount != "" || s.changedCount != "") && !sendsStep {
		return nil, fmt.Errorf("%s has matched_count or changed_count, which only statements of classes that return StepResult can have", s.name)
	}
	return s, checkTexts(s.name, s.matchedCount, s.changedCount, s.controlCount, s.rows)
}

func (l *StatementList) checkIdents() error {
	idents := map[string]string{}
	for _, id := range slices.Concat(statementIdents, DefaultTokenNames.Reserved()) {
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
