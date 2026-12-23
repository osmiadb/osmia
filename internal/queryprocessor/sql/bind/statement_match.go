package bind

// StatementCases holds one handler for each Statement implementation.
// exhaustruct rejects a literal that omits a statement kind.
//
//exhaustruct:enforce
type StatementCases[R any] struct {
	Select            func(*Select) R
	Explain           func(*Explain) R
	Insert            func(*Insert) R
	Update            func(*Update) R
	Delete            func(*Delete) R
	TruncateTable     func(*TruncateTable) R
	SetAutoIncrement  func(*SetAutoIncrement) R
	PurgeTenant       func(*PurgeTenant) R
	FenceTenant       func(*FenceTenant) R
	UnfenceTenant     func(*UnfenceTenant) R
	CreateSchema      func(*CreateSchema) R
	DropSchema        func(*DropSchema) R
	CreateType        func(*CreateType) R
	DropType          func(*DropType) R
	CreateTable       func(*CreateTable) R
	DropTable         func(*DropTable) R
	AlterTable        func(*AlterTable) R
	CreateStream      func(*CreateStream) R
	AlterStream       func(*AlterStream) R
	DropStream        func(*DropStream) R
	TruncateStream    func(*TruncateStream) R
	CreateQueue       func(*CreateQueue) R
	TruncateQueue     func(*TruncateQueue) R
	Emit              func(*Emit) R
	Cancel            func(*Cancel) R
	TriggerSchedule   func(*TriggerSchedule) R
	Settle            func(*Settle) R
	InsertDeadLetters func(*InsertDeadLetters) R
	Redrive           func(*Redrive) R
	DeleteDeadLetters func(*DeleteDeadLetters) R
	SeekConsumer      func(*SeekConsumer) R
	CreateConsumer    func(*CreateConsumer) R
	AlterConsumer     func(*AlterConsumer) R
	DropConsumer      func(*DropConsumer) R
	CreateSchedule    func(*CreateSchedule) R
	AlterSchedule     func(*AlterSchedule) R
	DropSchedule      func(*DropSchedule) R
	CreateRole        func(*CreateRole) R
	DropRole          func(*DropRole) R
	GrantRole         func(*GrantRole) R
	RevokeRole        func(*RevokeRole) R
	GrantPrivileges   func(*GrantPrivileges) R
	RevokePrivileges  func(*RevokePrivileges) R
	CreateToken       func(*CreateToken) R
	AlterToken        func(*AlterToken) R
	DropToken         func(*DropToken) R
	CreateTokenIssuer func(*CreateTokenIssuer) R
	AlterTokenIssuer  func(*AlterTokenIssuer) R
	DropTokenIssuer   func(*DropTokenIssuer) R
	Nothing           func(*Nothing) R
}

// MatchStatement runs the handler in c matching s.
func MatchStatement[R any](s Statement, c StatementCases[R]) R {
	m := &statementMatcher[R]{cases: c}
	s.accept(m)
	return m.out
}

type statementVisitor interface {
	selectStmt(*Select)
	explain(*Explain)
	insert(*Insert)
	update(*Update)
	deleteStmt(*Delete)
	truncateTable(*TruncateTable)
	setAutoIncrement(*SetAutoIncrement)
	purgeTenant(*PurgeTenant)
	fenceTenant(*FenceTenant)
	unfenceTenant(*UnfenceTenant)
	createSchema(*CreateSchema)
	dropSchema(*DropSchema)
	createType(*CreateType)
	dropType(*DropType)
	createTable(*CreateTable)
	dropTable(*DropTable)
	alterTable(*AlterTable)
	createStream(*CreateStream)
	alterStream(*AlterStream)
	dropStream(*DropStream)
	truncateStream(*TruncateStream)
	createQueue(*CreateQueue)
	truncateQueue(*TruncateQueue)
	emit(*Emit)
	cancel(*Cancel)
	triggerSchedule(*TriggerSchedule)
	settle(*Settle)
	insertDeadLetters(*InsertDeadLetters)
	redrive(*Redrive)
	deleteDeadLetters(*DeleteDeadLetters)
	seekConsumer(*SeekConsumer)
	createConsumer(*CreateConsumer)
	alterConsumer(*AlterConsumer)
	dropConsumer(*DropConsumer)
	createSchedule(*CreateSchedule)
	alterSchedule(*AlterSchedule)
	dropSchedule(*DropSchedule)
	createRole(*CreateRole)
	dropRole(*DropRole)
	grantRole(*GrantRole)
	revokeRole(*RevokeRole)
	grantPrivileges(*GrantPrivileges)
	revokePrivileges(*RevokePrivileges)
	createToken(*CreateToken)
	alterToken(*AlterToken)
	dropToken(*DropToken)
	createTokenIssuer(*CreateTokenIssuer)
	alterTokenIssuer(*AlterTokenIssuer)
	dropTokenIssuer(*DropTokenIssuer)
	nothing(*Nothing)
}

type statementMatcher[R any] struct {
	cases StatementCases[R]
	out   R
}

func (m *statementMatcher[R]) selectStmt(s *Select)           { m.out = m.cases.Select(s) }
func (m *statementMatcher[R]) explain(s *Explain)             { m.out = m.cases.Explain(s) }
func (m *statementMatcher[R]) insert(s *Insert)               { m.out = m.cases.Insert(s) }
func (m *statementMatcher[R]) update(s *Update)               { m.out = m.cases.Update(s) }
func (m *statementMatcher[R]) deleteStmt(s *Delete)           { m.out = m.cases.Delete(s) }
func (m *statementMatcher[R]) truncateTable(s *TruncateTable) { m.out = m.cases.TruncateTable(s) }
func (m *statementMatcher[R]) setAutoIncrement(s *SetAutoIncrement) {
	m.out = m.cases.SetAutoIncrement(s)
}
func (m *statementMatcher[R]) purgeTenant(s *PurgeTenant)         { m.out = m.cases.PurgeTenant(s) }
func (m *statementMatcher[R]) fenceTenant(s *FenceTenant)         { m.out = m.cases.FenceTenant(s) }
func (m *statementMatcher[R]) unfenceTenant(s *UnfenceTenant)     { m.out = m.cases.UnfenceTenant(s) }
func (m *statementMatcher[R]) createSchema(s *CreateSchema)       { m.out = m.cases.CreateSchema(s) }
func (m *statementMatcher[R]) dropSchema(s *DropSchema)           { m.out = m.cases.DropSchema(s) }
func (m *statementMatcher[R]) createType(s *CreateType)           { m.out = m.cases.CreateType(s) }
func (m *statementMatcher[R]) dropType(s *DropType)               { m.out = m.cases.DropType(s) }
func (m *statementMatcher[R]) createTable(s *CreateTable)         { m.out = m.cases.CreateTable(s) }
func (m *statementMatcher[R]) dropTable(s *DropTable)             { m.out = m.cases.DropTable(s) }
func (m *statementMatcher[R]) alterTable(s *AlterTable)           { m.out = m.cases.AlterTable(s) }
func (m *statementMatcher[R]) createStream(s *CreateStream)       { m.out = m.cases.CreateStream(s) }
func (m *statementMatcher[R]) alterStream(s *AlterStream)         { m.out = m.cases.AlterStream(s) }
func (m *statementMatcher[R]) dropStream(s *DropStream)           { m.out = m.cases.DropStream(s) }
func (m *statementMatcher[R]) truncateStream(s *TruncateStream)   { m.out = m.cases.TruncateStream(s) }
func (m *statementMatcher[R]) createQueue(s *CreateQueue)         { m.out = m.cases.CreateQueue(s) }
func (m *statementMatcher[R]) truncateQueue(s *TruncateQueue)     { m.out = m.cases.TruncateQueue(s) }
func (m *statementMatcher[R]) emit(s *Emit)                       { m.out = m.cases.Emit(s) }
func (m *statementMatcher[R]) cancel(s *Cancel)                   { m.out = m.cases.Cancel(s) }
func (m *statementMatcher[R]) triggerSchedule(s *TriggerSchedule) { m.out = m.cases.TriggerSchedule(s) }
func (m *statementMatcher[R]) settle(s *Settle)                   { m.out = m.cases.Settle(s) }
func (m *statementMatcher[R]) insertDeadLetters(s *InsertDeadLetters) {
	m.out = m.cases.InsertDeadLetters(s)
}
func (m *statementMatcher[R]) redrive(s *Redrive) { m.out = m.cases.Redrive(s) }
func (m *statementMatcher[R]) deleteDeadLetters(s *DeleteDeadLetters) {
	m.out = m.cases.DeleteDeadLetters(s)
}
func (m *statementMatcher[R]) seekConsumer(s *SeekConsumer)       { m.out = m.cases.SeekConsumer(s) }
func (m *statementMatcher[R]) createConsumer(s *CreateConsumer)   { m.out = m.cases.CreateConsumer(s) }
func (m *statementMatcher[R]) alterConsumer(s *AlterConsumer)     { m.out = m.cases.AlterConsumer(s) }
func (m *statementMatcher[R]) dropConsumer(s *DropConsumer)       { m.out = m.cases.DropConsumer(s) }
func (m *statementMatcher[R]) createSchedule(s *CreateSchedule)   { m.out = m.cases.CreateSchedule(s) }
func (m *statementMatcher[R]) alterSchedule(s *AlterSchedule)     { m.out = m.cases.AlterSchedule(s) }
func (m *statementMatcher[R]) dropSchedule(s *DropSchedule)       { m.out = m.cases.DropSchedule(s) }
func (m *statementMatcher[R]) createRole(s *CreateRole)           { m.out = m.cases.CreateRole(s) }
func (m *statementMatcher[R]) dropRole(s *DropRole)               { m.out = m.cases.DropRole(s) }
func (m *statementMatcher[R]) grantRole(s *GrantRole)             { m.out = m.cases.GrantRole(s) }
func (m *statementMatcher[R]) revokeRole(s *RevokeRole)           { m.out = m.cases.RevokeRole(s) }
func (m *statementMatcher[R]) grantPrivileges(s *GrantPrivileges) { m.out = m.cases.GrantPrivileges(s) }
func (m *statementMatcher[R]) revokePrivileges(s *RevokePrivileges) {
	m.out = m.cases.RevokePrivileges(s)
}
func (m *statementMatcher[R]) createToken(s *CreateToken) { m.out = m.cases.CreateToken(s) }
func (m *statementMatcher[R]) alterToken(s *AlterToken)   { m.out = m.cases.AlterToken(s) }
func (m *statementMatcher[R]) dropToken(s *DropToken)     { m.out = m.cases.DropToken(s) }
func (m *statementMatcher[R]) createTokenIssuer(s *CreateTokenIssuer) {
	m.out = m.cases.CreateTokenIssuer(s)
}
func (m *statementMatcher[R]) alterTokenIssuer(s *AlterTokenIssuer) {
	m.out = m.cases.AlterTokenIssuer(s)
}
func (m *statementMatcher[R]) dropTokenIssuer(s *DropTokenIssuer) {
	m.out = m.cases.DropTokenIssuer(s)
}
func (m *statementMatcher[R]) nothing(s *Nothing) { m.out = m.cases.Nothing(s) }

func (s *Select) accept(v statementVisitor)            { v.selectStmt(s) }
func (s *Explain) accept(v statementVisitor)           { v.explain(s) }
func (s *Insert) accept(v statementVisitor)            { v.insert(s) }
func (s *Update) accept(v statementVisitor)            { v.update(s) }
func (s *Delete) accept(v statementVisitor)            { v.deleteStmt(s) }
func (s *TruncateTable) accept(v statementVisitor)     { v.truncateTable(s) }
func (s *SetAutoIncrement) accept(v statementVisitor)  { v.setAutoIncrement(s) }
func (s *PurgeTenant) accept(v statementVisitor)       { v.purgeTenant(s) }
func (s *FenceTenant) accept(v statementVisitor)       { v.fenceTenant(s) }
func (s *UnfenceTenant) accept(v statementVisitor)     { v.unfenceTenant(s) }
func (s *CreateSchema) accept(v statementVisitor)      { v.createSchema(s) }
func (s *DropSchema) accept(v statementVisitor)        { v.dropSchema(s) }
func (s *CreateType) accept(v statementVisitor)        { v.createType(s) }
func (s *DropType) accept(v statementVisitor)          { v.dropType(s) }
func (s *CreateTable) accept(v statementVisitor)       { v.createTable(s) }
func (s *DropTable) accept(v statementVisitor)         { v.dropTable(s) }
func (s *AlterTable) accept(v statementVisitor)        { v.alterTable(s) }
func (s *CreateStream) accept(v statementVisitor)      { v.createStream(s) }
func (s *AlterStream) accept(v statementVisitor)       { v.alterStream(s) }
func (s *DropStream) accept(v statementVisitor)        { v.dropStream(s) }
func (s *TruncateStream) accept(v statementVisitor)    { v.truncateStream(s) }
func (s *CreateQueue) accept(v statementVisitor)       { v.createQueue(s) }
func (s *TruncateQueue) accept(v statementVisitor)     { v.truncateQueue(s) }
func (s *Emit) accept(v statementVisitor)              { v.emit(s) }
func (s *Cancel) accept(v statementVisitor)            { v.cancel(s) }
func (s *TriggerSchedule) accept(v statementVisitor)   { v.triggerSchedule(s) }
func (s *Settle) accept(v statementVisitor)            { v.settle(s) }
func (s *InsertDeadLetters) accept(v statementVisitor) { v.insertDeadLetters(s) }
func (s *Redrive) accept(v statementVisitor)           { v.redrive(s) }
func (s *DeleteDeadLetters) accept(v statementVisitor) { v.deleteDeadLetters(s) }
func (s *SeekConsumer) accept(v statementVisitor)      { v.seekConsumer(s) }
func (s *CreateConsumer) accept(v statementVisitor)    { v.createConsumer(s) }
func (s *AlterConsumer) accept(v statementVisitor)     { v.alterConsumer(s) }
func (s *DropConsumer) accept(v statementVisitor)      { v.dropConsumer(s) }
func (s *CreateSchedule) accept(v statementVisitor)    { v.createSchedule(s) }
func (s *AlterSchedule) accept(v statementVisitor)     { v.alterSchedule(s) }
func (s *DropSchedule) accept(v statementVisitor)      { v.dropSchedule(s) }
func (s *CreateRole) accept(v statementVisitor)        { v.createRole(s) }
func (s *DropRole) accept(v statementVisitor)          { v.dropRole(s) }
func (s *GrantRole) accept(v statementVisitor)         { v.grantRole(s) }
func (s *RevokeRole) accept(v statementVisitor)        { v.revokeRole(s) }
func (s *GrantPrivileges) accept(v statementVisitor)   { v.grantPrivileges(s) }
func (s *RevokePrivileges) accept(v statementVisitor)  { v.revokePrivileges(s) }
func (s *CreateToken) accept(v statementVisitor)       { v.createToken(s) }
func (s *AlterToken) accept(v statementVisitor)        { v.alterToken(s) }
func (s *DropToken) accept(v statementVisitor)         { v.dropToken(s) }
func (s *CreateTokenIssuer) accept(v statementVisitor) { v.createTokenIssuer(s) }
func (s *AlterTokenIssuer) accept(v statementVisitor)  { v.alterTokenIssuer(s) }
func (s *DropTokenIssuer) accept(v statementVisitor)   { v.dropTokenIssuer(s) }
func (s *Nothing) accept(v statementVisitor)           { v.nothing(s) }
