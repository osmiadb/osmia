package queryprocessor

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type bindSource = plancache.BindSource
type prepared = plancache.Prepared
type reusedPlan = plancache.Reused

func boundParamValues(params ParamMap) func(bind.ParamTable, []bind.OptionalItem) (*bind.ParamValues, error) {
	return func(table bind.ParamTable, optionals []bind.OptionalItem) (*bind.ParamValues, error) {
		values, err := namedParams(params, table)
		if err != nil {
			return nil, err
		}
		omitted, err := bind.MaskOf(optionals, table, func(id int) bool { return params[table[id].Name].State == bind.ParamOmitted })
		if err != nil {
			return nil, err
		}
		return &bind.ParamValues{Values: values, Omitted: omitted}, nil
	}
}

type crossedTx struct {
	*txn.Tx
	tn tenant.Key
}

func (c crossedTx) Tenant() tenant.Key { return c.tn }

type crossedRead struct {
	*multiview.SingleView
	tn tenant.Key
}

func (c crossedRead) Tenant() tenant.Key { return c.tn }

var (
	_ exec.Txn             = crossedTx{}
	_ exec.SnapshotContext = crossedRead{}
)
