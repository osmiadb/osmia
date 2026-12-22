package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// CreateRole is CREATE ROLE [IF NOT EXISTS] <role>.
type CreateRole struct {
	At          int
	IfNotExists bool
	Name        *Ident
}

// DropRole is DROP ROLE [IF EXISTS] <role>.
type DropRole struct {
	At       int
	IfExists bool
	Name     *Ident
}

// GrantTargetKind identifies the ON target kind of a GRANT or REVOKE statement.
type GrantTargetKind uint8

const (
	GrantTargetNone GrantTargetKind = iota
	GrantTargetSchema
	GrantTargetTenantType
	GrantTargetTable
	GrantTargetStream
	GrantTargetQueue
	GrantTargetConsumer
	GrantTargetSchedule
)

// GrantSpec holds the shared clauses of GRANT and REVOKE.
type GrantSpec struct {
	RoleGrant  bool
	Member     *Ident
	Privileges []string
	TargetKind GrantTargetKind
	Target     *ObjectName
	Role       *Ident
}

// Grant is GRANT <priv>, ... [ON <kind> <name>] TO <role> or GRANT <role> TO <role>.
type Grant struct {
	At int
	GrantSpec
}

// Revoke is REVOKE <priv>, ... [ON <kind> <name>] FROM <role> or REVOKE <role> FROM <role>.
type Revoke struct {
	At int
	GrantSpec
}

// CreateToken is CREATE TOKEN [IF NOT EXISTS] <token> [WITH (<setting>, ...)].
type CreateToken struct {
	At          int
	IfNotExists bool
	Name        *Ident
	Settings    []*Setting
}

// AlterToken is ALTER TOKEN <token> SET (<setting>, ...).
type AlterToken struct {
	At       int
	Name     *Ident
	Settings []*Setting
}

// DropToken is DROP TOKEN [IF EXISTS] <token>.
type DropToken struct {
	At       int
	IfExists bool
	Name     *Ident
}

// Pos returns the starting byte offset of each auth statement.
func (n *CreateRole) Pos() int  { return n.At }
func (n *DropRole) Pos() int    { return n.At }
func (n *Grant) Pos() int       { return n.At }
func (n *Revoke) Pos() int      { return n.At }
func (n *CreateToken) Pos() int { return n.At }
func (n *AlterToken) Pos() int  { return n.At }
func (n *DropToken) Pos() int   { return n.At }

// Kind returns the statements.Kind of each auth statement.
func (*CreateRole) Kind() statements.Kind  { return statements.CreateRole }
func (*DropRole) Kind() statements.Kind    { return statements.DropRole }
func (*Grant) Kind() statements.Kind       { return statements.Grant }
func (*Revoke) Kind() statements.Kind      { return statements.Revoke }
func (*CreateToken) Kind() statements.Kind { return statements.CreateToken }
func (*AlterToken) Kind() statements.Kind  { return statements.AlterToken }
func (*DropToken) Kind() statements.Kind   { return statements.DropToken }

func (*CreateRole) syntaxNode()  {}
func (*DropRole) syntaxNode()    {}
func (*Grant) syntaxNode()       {}
func (*Revoke) syntaxNode()      {}
func (*CreateToken) syntaxNode() {}
func (*AlterToken) syntaxNode()  {}
func (*DropToken) syntaxNode()   {}

// isStaticTokenStmt distinguishes static TOKEN DDL from TOKEN ISSUER DDL when
// the third token may be the unquoted word "issuer" used as a token name.
func isStaticTokenStmt(p *parser) bool {
	if !isWord(p.peekAt(2), "ISSUER") {
		return true
	}
	after := p.peekAt(3)
	if isKeyword(after, "FOR") || isKeyword(after, "WITH") || after.kind == tSemicolon {
		return true
	}
	return isWord(p.peek(), "ALTER") && isWord(after, "SET") && p.peekAt(4).kind == tLParen
}

func parseCreateRole(p *parser) *CreateRole {
	c := &CreateRole{At: p.advance().pos}
	p.expectKeyword("ROLE")
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.ident("the name of a role")
	return c
}

func parseDropRole(p *parser) *DropRole {
	d := &DropRole{At: p.advance().pos}
	p.expectKeyword("ROLE")
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.ident("the name of a role")
	return d
}

func parseGrant(p *parser) *Grant {
	at := p.advance().pos
	return &Grant{At: at, GrantSpec: parseGrantSpec(p, false)}
}

func parseRevoke(p *parser) *Revoke {
	at := p.advance().pos
	return &Revoke{At: at, GrantSpec: parseGrantSpec(p, true)}
}

var singlePrivilegeWords = map[string]bool{
	"CREATE":    true,
	"ALTER":     true,
	"DROP":      true,
	"ALL":       true,
	"FENCE":     true,
	"PURGE":     true,
	"SELECT":    true,
	"INSERT":    true,
	"UPDATE":    true,
	"DELETE":    true,
	"TRUNCATE":  true,
	"JOB":       true,
	"EMIT":      true,
	"SUBSCRIBE": true,
	"CONSUME":   true,
	"SEEK":      true,
	"REDRIVE":   true,
	"PAUSE":     true,
	"TRIGGER":   true,
}

func parseGrantSpec(p *parser, revoke bool) GrantSpec {
	endWord := "TO"
	if revoke {
		endWord = "FROM"
	}
	var spec GrantSpec
	// A single token followed directly by TO/FROM is a role grant unless it is
	// a reserved word or an unquoted privilege keyword.
	first := p.peek()
	if isWord(p.peekAt(1), endWord) && isName(first) {
		isPriv := first.kind == tIdent && singlePrivilegeWords[upperASCII(first.text)]
		if !isPriv {
			spec.RoleGrant = true
			spec.Member = p.ident("the name of a role")
			expectGrantEnd(p, revoke)
			spec.Role = p.ident("the name of a role")
			return spec
		}
	}
	if isKeyword(first, "SELECT") || isKeyword(first, "CREATE") || isKeyword(first, "ALL") {
		if isWord(p.peekAt(1), endWord) {
			spec.Privileges = []string{parsePrivilege(p)}
			expectGrantEnd(p, revoke)
			spec.Role = p.ident("the name of a role")
			return spec
		}
	}
	for {
		spec.Privileges = append(spec.Privileges, parsePrivilege(p))
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	if p.acceptKeyword("ON") {
		spec.TargetKind, spec.Target = parseGrantTarget(p)
	}
	expectGrantEnd(p, revoke)
	spec.Role = p.ident("the name of a role")
	return spec
}

func expectGrantEnd(p *parser, revoke bool) {
	if revoke {
		p.expectKeyword("FROM")
		return
	}
	p.expectKeyword("TO")
}

func parsePrivilege(p *parser) string {
	t := p.peek()
	switch {
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "SCHEMA"):
		p.advance()
		p.advance()
		return "CREATE SCHEMA"
	case isWord(t, "ANY") && isWord(p.peekAt(1), "TENANT"):
		p.advance()
		p.advance()
		return "ANY TENANT"
	case isWord(t, "CROSS") && isWord(p.peekAt(1), "TENANT") && isWord(p.peekAt(2), "SELECT"):
		p.advance()
		p.advance()
		p.advance()
		return "CROSS TENANT SELECT"
	case isWord(t, "EMIT") && isWord(p.peekAt(1), "ASYNC"):
		p.advance()
		p.advance()
		return "EMIT ASYNC"
	}
	if t.kind != tIdent && t.kind != tKeyword {
		p.unexpected("a privilege")
	}
	word := upperASCII(t.text)
	if !singlePrivilegeWords[word] {
		p.unexpected("a privilege")
	}
	p.advance()
	return word
}

func parseGrantTarget(p *parser) (GrantTargetKind, *ObjectName) {
	switch {
	case p.acceptKeyword("SCHEMA"):
		name := p.ident("the name of a schema")
		return GrantTargetSchema, &ObjectName{Name: name}
	case isWord(p.peek(), "TENANT") && isWord(p.peekAt(1), "TYPE"):
		p.advance()
		p.advance()
		return GrantTargetTenantType, p.objectName("the name of a tenant type")
	case p.acceptKeyword("TABLE"):
		return GrantTargetTable, p.objectName("the name of a table")
	case p.acceptKeyword("STREAM"):
		return GrantTargetStream, p.objectName("the name of a stream")
	case p.acceptKeyword("QUEUE"):
		return GrantTargetQueue, p.objectName("the name of a queue")
	case p.acceptKeyword("CONSUMER"):
		return GrantTargetConsumer, p.objectName("the name of a consumer")
	case p.acceptKeyword("SCHEDULE"):
		return GrantTargetSchedule, p.objectName("the name of a schedule")
	}
	p.unexpected("SCHEMA, TENANT TYPE, TABLE, STREAM, QUEUE, CONSUMER, or SCHEDULE")
	return GrantTargetNone, nil
}

func parseCreateToken(p *parser) *CreateToken {
	c := &CreateToken{At: p.advance().pos}
	p.expectKeyword("TOKEN")
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.ident("the name of a token")
	if p.acceptKeyword("WITH") {
		c.Settings = p.settings()
	}
	return c
}

func parseAlterToken(p *parser) *AlterToken {
	a := &AlterToken{At: p.advance().pos}
	p.expectKeyword("TOKEN")
	a.Name = p.ident("the name of a token")
	p.expectKeyword("SET")
	a.Settings = p.settings()
	return a
}

func parseDropToken(p *parser) *DropToken {
	d := &DropToken{At: p.advance().pos}
	p.expectKeyword("TOKEN")
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.ident("the name of a token")
	return d
}
