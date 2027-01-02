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
	DDLJobPlan        func(*DDLJobPlan) R
	CreateEvent       func(*CreateEvent) R
	AlterEvent        func(*AlterEvent) R
	DropEvent         func(*DropEvent) R
	TruncateEvent     func(*TruncateEvent) R
	EmitEvent         func(*EmitEvent) R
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

type statementVisitors struct {
	dml    queryDMLVisitor
	schema schemaDDLVisitor
	stream streamQueueVisitor
	auth   authControlVisitor
}

type queryDMLVisitor interface {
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
}

type schemaDDLVisitor interface {
	createSchema(*CreateSchema)
	dropSchema(*DropSchema)
	createType(*CreateType)
	dropType(*DropType)
	createTable(*CreateTable)
	dropTable(*DropTable)
	alterTable(*AlterTable)
	ddlJobPlan(*DDLJobPlan)
}

type streamQueueVisitor interface {
	createEvent(*CreateEvent)
	alterEvent(*AlterEvent)
	dropEvent(*DropEvent)
	truncateEvent(*TruncateEvent)
	emitEvent(*EmitEvent)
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
	createConsumer(*CreateConsumer)
	alterConsumer(*AlterConsumer)
	dropConsumer(*DropConsumer)
	createSchedule(*CreateSchedule)
	alterSchedule(*AlterSchedule)
	dropSchedule(*DropSchedule)
}

type authControlVisitor interface {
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

type queryDMLMatcher[R any] struct {
	cases *StatementCases[R]
	out   *R
}

func (m queryDMLMatcher[R]) selectStmt(s *Select)           { *m.out = m.cases.Select(s) }
func (m queryDMLMatcher[R]) explain(s *Explain)             { *m.out = m.cases.Explain(s) }
func (m queryDMLMatcher[R]) insert(s *Insert)               { *m.out = m.cases.Insert(s) }
func (m queryDMLMatcher[R]) update(s *Update)               { *m.out = m.cases.Update(s) }
func (m queryDMLMatcher[R]) deleteStmt(s *Delete)           { *m.out = m.cases.Delete(s) }
func (m queryDMLMatcher[R]) truncateTable(s *TruncateTable) { *m.out = m.cases.TruncateTable(s) }
func (m queryDMLMatcher[R]) setAutoIncrement(s *SetAutoIncrement) {
	*m.out = m.cases.SetAutoIncrement(s)
}
func (m queryDMLMatcher[R]) purgeTenant(s *PurgeTenant)     { *m.out = m.cases.PurgeTenant(s) }
func (m queryDMLMatcher[R]) fenceTenant(s *FenceTenant)     { *m.out = m.cases.FenceTenant(s) }
func (m queryDMLMatcher[R]) unfenceTenant(s *UnfenceTenant) { *m.out = m.cases.UnfenceTenant(s) }

type schemaDDLMatcher[R any] struct {
	cases *StatementCases[R]
	out   *R
}

func (m schemaDDLMatcher[R]) createSchema(s *CreateSchema) { *m.out = m.cases.CreateSchema(s) }
func (m schemaDDLMatcher[R]) dropSchema(s *DropSchema)     { *m.out = m.cases.DropSchema(s) }
func (m schemaDDLMatcher[R]) createType(s *CreateType)     { *m.out = m.cases.CreateType(s) }
func (m schemaDDLMatcher[R]) dropType(s *DropType)         { *m.out = m.cases.DropType(s) }
func (m schemaDDLMatcher[R]) createTable(s *CreateTable)   { *m.out = m.cases.CreateTable(s) }
func (m schemaDDLMatcher[R]) dropTable(s *DropTable)       { *m.out = m.cases.DropTable(s) }
func (m schemaDDLMatcher[R]) alterTable(s *AlterTable)     { *m.out = m.cases.AlterTable(s) }
func (m schemaDDLMatcher[R]) ddlJobPlan(s *DDLJobPlan)     { *m.out = m.cases.DDLJobPlan(s) }

type streamQueueMatcher[R any] struct {
	cases *StatementCases[R]
	out   *R
}

func (m streamQueueMatcher[R]) createEvent(s *CreateEvent)       { *m.out = m.cases.CreateEvent(s) }
func (m streamQueueMatcher[R]) alterEvent(s *AlterEvent)         { *m.out = m.cases.AlterEvent(s) }
func (m streamQueueMatcher[R]) dropEvent(s *DropEvent)           { *m.out = m.cases.DropEvent(s) }
func (m streamQueueMatcher[R]) truncateEvent(s *TruncateEvent)   { *m.out = m.cases.TruncateEvent(s) }
func (m streamQueueMatcher[R]) emitEvent(s *EmitEvent)           { *m.out = m.cases.EmitEvent(s) }
func (m streamQueueMatcher[R]) createStream(s *CreateStream)     { *m.out = m.cases.CreateStream(s) }
func (m streamQueueMatcher[R]) alterStream(s *AlterStream)       { *m.out = m.cases.AlterStream(s) }
func (m streamQueueMatcher[R]) dropStream(s *DropStream)         { *m.out = m.cases.DropStream(s) }
func (m streamQueueMatcher[R]) truncateStream(s *TruncateStream) { *m.out = m.cases.TruncateStream(s) }
func (m streamQueueMatcher[R]) createQueue(s *CreateQueue)       { *m.out = m.cases.CreateQueue(s) }
func (m streamQueueMatcher[R]) truncateQueue(s *TruncateQueue)   { *m.out = m.cases.TruncateQueue(s) }
func (m streamQueueMatcher[R]) emit(s *Emit)                     { *m.out = m.cases.Emit(s) }
func (m streamQueueMatcher[R]) cancel(s *Cancel)                 { *m.out = m.cases.Cancel(s) }
func (m streamQueueMatcher[R]) triggerSchedule(s *TriggerSchedule) {
	*m.out = m.cases.TriggerSchedule(s)
}
func (m streamQueueMatcher[R]) settle(s *Settle) { *m.out = m.cases.Settle(s) }
func (m streamQueueMatcher[R]) insertDeadLetters(s *InsertDeadLetters) {
	*m.out = m.cases.InsertDeadLetters(s)
}
func (m streamQueueMatcher[R]) redrive(s *Redrive) { *m.out = m.cases.Redrive(s) }
func (m streamQueueMatcher[R]) deleteDeadLetters(s *DeleteDeadLetters) {
	*m.out = m.cases.DeleteDeadLetters(s)
}
func (m streamQueueMatcher[R]) createConsumer(s *CreateConsumer) { *m.out = m.cases.CreateConsumer(s) }
func (m streamQueueMatcher[R]) alterConsumer(s *AlterConsumer)   { *m.out = m.cases.AlterConsumer(s) }
func (m streamQueueMatcher[R]) dropConsumer(s *DropConsumer)     { *m.out = m.cases.DropConsumer(s) }
func (m streamQueueMatcher[R]) createSchedule(s *CreateSchedule) { *m.out = m.cases.CreateSchedule(s) }
func (m streamQueueMatcher[R]) alterSchedule(s *AlterSchedule)   { *m.out = m.cases.AlterSchedule(s) }
func (m streamQueueMatcher[R]) dropSchedule(s *DropSchedule)     { *m.out = m.cases.DropSchedule(s) }

type authControlMatcher[R any] struct {
	cases *StatementCases[R]
	out   *R
}

func (m authControlMatcher[R]) createRole(s *CreateRole) { *m.out = m.cases.CreateRole(s) }
func (m authControlMatcher[R]) dropRole(s *DropRole)     { *m.out = m.cases.DropRole(s) }
func (m authControlMatcher[R]) grantRole(s *GrantRole)   { *m.out = m.cases.GrantRole(s) }
func (m authControlMatcher[R]) revokeRole(s *RevokeRole) { *m.out = m.cases.RevokeRole(s) }
func (m authControlMatcher[R]) grantPrivileges(s *GrantPrivileges) {
	*m.out = m.cases.GrantPrivileges(s)
}
func (m authControlMatcher[R]) revokePrivileges(s *RevokePrivileges) {
	*m.out = m.cases.RevokePrivileges(s)
}
func (m authControlMatcher[R]) createToken(s *CreateToken) { *m.out = m.cases.CreateToken(s) }
func (m authControlMatcher[R]) alterToken(s *AlterToken)   { *m.out = m.cases.AlterToken(s) }
func (m authControlMatcher[R]) dropToken(s *DropToken)     { *m.out = m.cases.DropToken(s) }
func (m authControlMatcher[R]) createTokenIssuer(s *CreateTokenIssuer) {
	*m.out = m.cases.CreateTokenIssuer(s)
}
func (m authControlMatcher[R]) alterTokenIssuer(s *AlterTokenIssuer) {
	*m.out = m.cases.AlterTokenIssuer(s)
}
func (m authControlMatcher[R]) dropTokenIssuer(s *DropTokenIssuer) {
	*m.out = m.cases.DropTokenIssuer(s)
}
func (m authControlMatcher[R]) nothing(s *Nothing) { *m.out = m.cases.Nothing(s) }

// MatchStatement runs the handler in c matching s.
func MatchStatement[R any](s Statement, c StatementCases[R]) R {
	var out R
	s.accept(statementVisitors{
		dml:    queryDMLMatcher[R]{cases: &c, out: &out},
		schema: schemaDDLMatcher[R]{cases: &c, out: &out},
		stream: streamQueueMatcher[R]{cases: &c, out: &out},
		auth:   authControlMatcher[R]{cases: &c, out: &out},
	})
	return out
}
