package access

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A condition on the primary key of the target of a link whose range is
// empty is FALSE on the rows of the source whose link is unset when it is
// FALSE on NULL, as IN (<query with no row>) is, and UNKNOWN on them when
// it is UNKNOWN on NULL, as has(ARRAY[], <col>) is. So NOT keeps the rows
// whose link is unset for the first, and drops them for the second.
func TestAnEmptyPrimaryKeyConditionOfALinkTargetIsFalseOnAnUnsetLinkWhenItIsFalseOnNull(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	// targets (id INT64, other INT64, PRIMARY KEY (id), INDEX (other))
	targetsDef := catalog.NewTable(531)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "other", Type: i64}} {
		if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := targetsDef.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	// sources (id INT64, tid Nullable(INT64), PRIMARY KEY (id), INDEX (tid))
	sourcesDef := catalog.NewTable(532)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "tid", Type: ni64}} {
		if _, err := sourcesDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := sourcesDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tidIdx, err := sourcesDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	targets := codec.Prepare(catalog.TableRef{Def: targetsDef, Name: "public.targets"})
	sources := codec.Prepare(catalog.TableRef{Def: sourcesDef, Name: "public.sources"})
	tx := newBitmapMemTxn()
	acct := statement(t)
	if err := rowwrite.Apply(tx, acct, &targets, "VALUES", rowwrite.Change{New: checkedRow(t, targets, []types.Value{types.Int64Value(1), types.Int64Value(10)})}); err != nil {
		t.Fatal(err)
	}
	// The source 1 names the target 1, and 2 no target.
	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(1)},
		{types.Int64Value(2), types.Null()},
	} {
		if err := rowwrite.Apply(tx, acct, &sources, "VALUES", rowwrite.Change{New: checkedRow(t, sources, r)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name  string
		match KeyMatch
		want  []uint64
	}{
		{name: "NOT (id IN (<query with no row>))", match: KeyMatchEmptyFalse{}, want: []uint64{1, 2}},
		{name: "NOT has(ARRAY[], id)", match: KeyMatchEmptyNullUnknown{}, want: []uint64{1}},
	} {
		link := BitmapLinkExpr{
			Hops: []scanplan.LinkHop[codec.Table, catalog.ReadSource]{{
				Origin:   sources,
				Target:   targets,
				Nullable: true,
				Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 1, Nullable: true, Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: tidIdx}}},
			}},
			Target: BitmapTargetPred{Expr: PKPred{Match: c.match}},
		}
		res, err := EvalBitmap(source.TransactionalScan(tx, tx), acct, sources, NotPred{Child: LinkPred{Link: link}})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		var got []uint64
		res.Rows.ForEach(func(id uint64) bool { got = append(got, id); return true })
		res.Release()
		if !slices.Equal(got, c.want) {
			t.Errorf("%s gives the rows %v, want %v", c.name, got, c.want)
		}
	}
}
