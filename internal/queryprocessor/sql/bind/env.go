package bind

import (
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Env is what the expressions of one run of a query read besides the row:
// the values of the parameters, the transaction time, the source of the
// UUIDs, the account in which they count their work, the rows of the query
// levels that enclose the query, what runs its subqueries, and the rows that
// the transaction added. The executor
// builds one Env for each run of a statement, and passes it to every
// evaluation of the run, with the row of each. A run of a subquery has its
// own Env, which differs in Outer and Queries alone.
//
// The row and the Env are two arguments of an evaluation: the row changes at
// each row, and the Env stays for the run. So the executor builds no value
// for each row, and an evaluation inside another, with another row, does not
// change the Env of the outer one.
type Env struct {
	// Params holds the values of the parameters, in their order.
	Params []types.Value
	// Omitted holds the OPTIONAL items that the request of the run omits.
	Omitted OptionalMask
	// Now is the transaction time, to the microsecond: the leader time at
	// which the transaction took its snapshot. A batch that the server runs
	// again takes a new snapshot, so each run of it has the time of its own
	// start. NOW() returns it.
	Now time.Time
	// IDs gives the values of uuidv7() and uuidv4().
	IDs IDs
	// Work counts the work of the evaluations in the account of the
	// statement, which stops them when the statement must end.
	Work Work
	// Outer is the frame of the query level that encloses the query of the
	// run: the row for which the subquery runs. It is nil in a run of the
	// query of the statement itself.
	Outer *Frame
	// Queries runs the subqueries of the statement.
	Queries QueryRunner
	// Inserts gives the rows that the transaction added, which
	// last_insert_value() reads.
	Inserts Inserts
}

// Inserts gives the rows that a transaction added to the tables.
type Inserts interface {
	// LastInserted returns the last row that the transaction added to the
	// table id, with the definition of the table that the row has, and
	// false when it added no row to the table.
	LastInserted(id catalog.ObjectID) (*catalog.Table, []types.Value, bool)
}

// Frame is the row of a query level, as the queries inside the level read
// it: the row for which a subquery runs, and the frame of the level that
// encloses that level.
type Frame struct {
	// Row holds the values of the columns of the items of FROM of the
	// level, as the row of Expr.Eval does.
	Row []types.Value
	// Outer is the frame of the level that encloses the level, or nil.
	Outer *Frame
}

// QueryRunner runs the subqueries of a statement. The executor is the
// QueryRunner of the Env that it builds.
type QueryRunner interface {
	// Run runs the subquery q for the row row of the query level of the
	// expression that holds q, in the environment env of that level. It
	// calls fn with each row of the result of q, which has one value for
	// each column of q, and with the size of the row in the working memory
	// of the statement, until fn returns false. The query of q reads row
	// and the rows of env.Outer as the rows of the levels that enclose it.
	// Each call runs q again.
	Run(q *Subquery, row []types.Value, env *Env, fn func(row []types.Value, size int) (bool, error)) error
	// Keep returns the result of the subquery q that build gives, for a q
	// that gives the same rows at each run. The first call for q in a run
	// of the statement calls build, and each later call returns what that
	// call returned. hold counts a row that the result holds, of size
	// bytes, in the working memory of the statement until the statement
	// ends. When build fails, Keep keeps nothing, the statement holds none
	// of the rows that build held, and the next call calls build again.
	Keep(q *Subquery, build func(hold func(size int) error) (any, error)) (any, error)
	// Follow returns the row that the primary key values key name in the target
	// of the path p: a value for each column of the target. found is false
	// when the target has no such row. tenantID is the tenant ID of the origin
	// row when the statement reads a TENANT KEY target across tenants, and ""
	// otherwise. The read of the row is a read of the transaction. Follow keeps
	// the last row of each path, and a call with the same key and tenant
	// returns it without a read, until the statement writes.
	Follow(p *Path, key []types.Value, tenantID string) (row []types.Value, found bool, err error)
	// SemiMode returns the way that the statement reads the inner rows of
	// the semi-join s, which it chooses when s is a semi-join of a scan of
	// the statement that has not chosen: env is the Env of the level of s.
	// It is SemiUnchosen for another semi-join.
	SemiMode(s *SemiJoin, env *Env) (SemiMode, error)
	// ProbeSemi reports whether the inner rows of the semi-join s have a
	// row of the key key, which the row row of the level of s in env gives,
	// through a run of the Probe of s. The reads of the run are reads of the
	// transaction.
	ProbeSemi(s *SemiJoin, key, row []types.Value, env *Env) (bool, error)
}

// IDs gives new UUIDs. Its methods are safe for concurrent use.
type IDs interface {
	// NewV7 returns a UUID of version 7. It is greater than every UUID that
	// NewV7 of the leader returned before, and every UUID that a committed
	// transaction wrote.
	NewV7() uuid.UUID
	// NewV4 returns a random UUID of version 4.
	NewV4() uuid.UUID
}
