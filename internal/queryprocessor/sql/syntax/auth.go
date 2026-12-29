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

// GrantTarget is the sealed target of a privilege GRANT or REVOKE statement.
type GrantTarget interface {
	grantTarget()
}

// InstanceGrantTarget targets instance-wide privileges (no ON clause).
type InstanceGrantTarget struct{}

// SchemaGrantTarget targets ON SCHEMA <name>.
type SchemaGrantTarget struct{ Name *Ident }

// TenantTypeGrantTarget targets ON TENANT TYPE <name>.
type TenantTypeGrantTarget struct{ Name *ObjectName }

// TableGrantTarget targets ON TABLE <name>.
type TableGrantTarget struct{ Name *ObjectName }

// StreamGrantTarget targets ON STREAM <name>.
type StreamGrantTarget struct{ Name *ObjectName }

// QueueGrantTarget targets ON QUEUE <name>.
type QueueGrantTarget struct{ Name *ObjectName }

// ConsumerGrantTarget targets ON CONSUMER <name>.
type ConsumerGrantTarget struct{ Name *ObjectName }

// ScheduleGrantTarget targets ON SCHEDULE <name>.
type ScheduleGrantTarget struct{ Name *ObjectName }

func (InstanceGrantTarget) grantTarget()   {}
func (SchemaGrantTarget) grantTarget()     {}
func (TenantTypeGrantTarget) grantTarget() {}
func (TableGrantTarget) grantTarget()      {}
func (StreamGrantTarget) grantTarget()     {}
func (QueueGrantTarget) grantTarget()      {}
func (ConsumerGrantTarget) grantTarget()   {}
func (ScheduleGrantTarget) grantTarget()   {}

// GrantSpec is the sealed clause shared by GRANT and REVOKE.
type GrantSpec interface {
	grantSpec()
}

// RoleGrantSpec is GRANT/REVOKE <member> TO/FROM <role>.
type RoleGrantSpec struct {
	Member *Ident
	Role   *Ident
}

// PrivilegeGrantSpec is GRANT/REVOKE <priv>, ... [ON <target>] TO/FROM <role>.
type PrivilegeGrantSpec struct {
	Privileges []string
	Target     GrantTarget
	Role       *Ident
}

func (*RoleGrantSpec) grantSpec()      {}
func (*PrivilegeGrantSpec) grantSpec() {}

// Grant is GRANT <priv>, ... [ON <kind> <name>] TO <role> or GRANT <role> TO <role>.
type Grant struct {
	At   int
	Spec GrantSpec
}

// Revoke is REVOKE <priv>, ... [ON <kind> <name>] FROM <role> or REVOKE <role> FROM <role>.
type Revoke struct {
	At   int
	Spec GrantSpec
}

// CreateToken is CREATE TOKEN [IF NOT EXISTS] <token> [SET <setting>, ...].
type CreateToken struct {
	At           int
	IfNotExists  bool
	Name         *Ident
	Settings     []*Setting
	SettingsForm SettingsForm
}

// AlterToken is ALTER TOKEN <token> SET <setting>, ....
type AlterToken struct {
	At           int
	Name         *Ident
	Settings     []*Setting
	SettingsForm SettingsForm
}

// DropToken is DROP TOKEN [IF EXISTS] <token>.
type DropToken struct {
	At       int
	IfExists bool
	Name     *Ident
}

// CreateTokenIssuer is CREATE TOKEN ISSUER [IF NOT EXISTS] <name> FOR '<issuer>' SET <setting>, ....
type CreateTokenIssuer struct {
	At           int
	IfNotExists  bool
	Name         *Ident
	Issuer       string
	Settings     []*Setting
	SettingsForm SettingsForm
}

// AlterTokenIssuer is ALTER TOKEN ISSUER <name> SET <setting>, ....
type AlterTokenIssuer struct {
	At           int
	Name         *Ident
	Settings     []*Setting
	SettingsForm SettingsForm
}

// DropTokenIssuer is DROP TOKEN ISSUER [IF EXISTS] <name>.
type DropTokenIssuer struct {
	At       int
	IfExists bool
	Name     *Ident
}

// Pos returns the starting byte offset of each auth statement.
func (n *CreateRole) Pos() int        { return n.At }
func (n *DropRole) Pos() int          { return n.At }
func (n *Grant) Pos() int             { return n.At }
func (n *Revoke) Pos() int            { return n.At }
func (n *CreateToken) Pos() int       { return n.At }
func (n *AlterToken) Pos() int        { return n.At }
func (n *DropToken) Pos() int         { return n.At }
func (n *CreateTokenIssuer) Pos() int { return n.At }
func (n *AlterTokenIssuer) Pos() int  { return n.At }
func (n *DropTokenIssuer) Pos() int   { return n.At }

// Kind returns the statements.Kind of each auth statement.
func (*CreateRole) Kind() statements.Kind        { return statements.CreateRole }
func (*DropRole) Kind() statements.Kind          { return statements.DropRole }
func (*Grant) Kind() statements.Kind             { return statements.Grant }
func (*Revoke) Kind() statements.Kind            { return statements.Revoke }
func (*CreateToken) Kind() statements.Kind       { return statements.CreateToken }
func (*AlterToken) Kind() statements.Kind        { return statements.AlterToken }
func (*DropToken) Kind() statements.Kind         { return statements.DropToken }
func (*CreateTokenIssuer) Kind() statements.Kind { return statements.CreateTokenIssuer }
func (*AlterTokenIssuer) Kind() statements.Kind  { return statements.AlterTokenIssuer }
func (*DropTokenIssuer) Kind() statements.Kind   { return statements.DropTokenIssuer }

func (*CreateRole) syntaxNode()        {}
func (*DropRole) syntaxNode()          {}
func (*Grant) syntaxNode()             {}
func (*Revoke) syntaxNode()            {}
func (*CreateToken) syntaxNode()       {}
func (*AlterToken) syntaxNode()        {}
func (*DropToken) syntaxNode()         {}
func (*CreateTokenIssuer) syntaxNode() {}
func (*AlterTokenIssuer) syntaxNode()  {}
func (*DropTokenIssuer) syntaxNode()   {}

// isStaticTokenStmt distinguishes static TOKEN DDL from TOKEN ISSUER DDL when
// the token after TOKEN is the unquoted word "issuer" (ASCII case-insensitive).
func isStaticTokenStmt(p *parser) bool {
	const nameIdx = 2
	if !isWord(p.peekAt(nameIdx), "ISSUER") {
		return true
	}
	after := p.peekAt(nameIdx + 1)
	if after.kind == tEOF || after.kind == tSemicolon {
		return true
	}
	if isWord(after, "SET") && isName(p.peekAt(nameIdx+2)) && p.peekAt(nameIdx+3).kind == tEq {
		return true
	}
	return legacyIsStaticTokenStmt(p, nameIdx)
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
	return &Grant{At: at, Spec: parseGrantSpec(p, false)}
}

func parseRevoke(p *parser) *Revoke {
	at := p.advance().pos
	return &Revoke{At: at, Spec: parseGrantSpec(p, true)}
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
	// A single token followed directly by TO/FROM is a role grant unless it is
	// a reserved word or an unquoted privilege keyword.
	first := p.peek()
	if isWord(p.peekAt(1), endWord) && isName(first) {
		isPriv := first.kind == tIdent && singlePrivilegeWords[upperASCII(first.text)]
		if !isPriv {
			member := p.ident("the name of a role")
			expectGrantEnd(p, revoke)
			role := p.ident("the name of a role")
			return &RoleGrantSpec{Member: member, Role: role}
		}
	}
	if isKeyword(first, "SELECT") || isKeyword(first, "CREATE") || isKeyword(first, "ALL") {
		if isWord(p.peekAt(1), endWord) {
			priv := parsePrivilege(p)
			expectGrantEnd(p, revoke)
			role := p.ident("the name of a role")
			return &PrivilegeGrantSpec{Privileges: []string{priv}, Target: InstanceGrantTarget{}, Role: role}
		}
	}
	var privs []string
	for {
		privs = append(privs, parsePrivilege(p))
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	var target GrantTarget = InstanceGrantTarget{}
	if p.acceptKeyword("ON") {
		target = parseGrantTarget(p)
	}
	expectGrantEnd(p, revoke)
	role := p.ident("the name of a role")
	return &PrivilegeGrantSpec{Privileges: privs, Target: target, Role: role}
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

func parseGrantTarget(p *parser) GrantTarget {
	switch {
	case p.acceptKeyword("SCHEMA"):
		return SchemaGrantTarget{Name: p.ident("the name of a schema")}
	case isWord(p.peek(), "TENANT") && isWord(p.peekAt(1), "TYPE"):
		p.advance()
		p.advance()
		return TenantTypeGrantTarget{Name: p.objectName("the name of a tenant type")}
	case p.acceptKeyword("TABLE"):
		return TableGrantTarget{Name: p.objectName("the name of a table")}
	case p.acceptKeyword("STREAM"):
		return StreamGrantTarget{Name: p.objectName("the name of a stream")}
	case p.acceptKeyword("QUEUE"):
		return QueueGrantTarget{Name: p.objectName("the name of a queue")}
	case p.acceptKeyword("CONSUMER"):
		return ConsumerGrantTarget{Name: p.objectName("the name of a consumer")}
	case p.acceptKeyword("SCHEDULE"):
		return ScheduleGrantTarget{Name: p.objectName("the name of a schedule")}
	}
	p.unexpected("SCHEMA, TENANT TYPE, TABLE, STREAM, QUEUE, CONSUMER, or SCHEDULE")
	return InstanceGrantTarget{}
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
	c.Settings, c.SettingsForm = p.parseOptionalCreateSettings()
	return c
}

func parseAlterToken(p *parser) *AlterToken {
	a := &AlterToken{At: p.advance().pos}
	p.expectKeyword("TOKEN")
	a.Name = p.ident("the name of a token")
	a.Settings, a.SettingsForm = p.parseAlterSettings()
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

func parseCreateTokenIssuer(p *parser) *CreateTokenIssuer {
	c := &CreateTokenIssuer{At: p.advance().pos}
	p.expectKeyword("TOKEN")
	p.expectKeyword("ISSUER")
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.ident("the name of a token issuer")
	p.expectKeyword("FOR")
	c.Issuer = p.expect(tString).text
	c.Settings, c.SettingsForm = p.parseRequiredCreateSettings()
	return c
}

func parseAlterTokenIssuer(p *parser) *AlterTokenIssuer {
	a := &AlterTokenIssuer{At: p.advance().pos}
	p.expectKeyword("TOKEN")
	p.expectKeyword("ISSUER")
	a.Name = p.ident("the name of a token issuer")
	a.Settings, a.SettingsForm = p.parseAlterSettings()
	return a
}

func parseDropTokenIssuer(p *parser) *DropTokenIssuer {
	d := &DropTokenIssuer{At: p.advance().pos}
	p.expectKeyword("TOKEN")
	p.expectKeyword("ISSUER")
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.ident("the name of a token issuer")
	return d
}
