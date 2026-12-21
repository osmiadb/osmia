package check

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
)

const autoIncrementsColumns = tablecheck.AutoIncrementsColumns

func sameRules(s *syntax.CreateTable, t *catalog.Table) error {
	return tablecheck.SameRules(s, t)
}
