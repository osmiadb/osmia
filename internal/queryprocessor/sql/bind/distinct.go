package bind

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"

// bindDistinct binds DISTINCT of s, after the items of the SELECT. sel is
// the SELECT part so far. A part with DISTINCT gives each row of its result
// once, by the equality of GROUP BY. Its rows are not one for each row that
// the items read, so ORDER BY reads the rows of the result.
func (queryBinder) bindDistinct(s *syntax.Select, sel *selectPart) error {
	if s.Distinct {
		sel.query.Distinct = true
		sel.orderByResult()
	}
	return nil
}
