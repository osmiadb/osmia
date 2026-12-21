package emitgo

import (
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

func TestTheCellOfAFixedValueShowsItsAmountAndUnit(t *testing.T) {
	cases := []struct {
		amount  uint64
		unit    model.FixedUnit
		divisor uint32
		want    string
	}{
		{7, model.UnitBytes, 0, "7 bytes"},
		{4, model.UnitKiB, 0, "4 KiB"},
		{16, model.UnitMiB, 0, "16 MiB"},
		{2, model.UnitGiB, 0, "2 GiB"},
		{100000, model.UnitCount, 0, "100,000"},
		{1024, model.UnitCount, 0, "1,024"},
		{999, model.UnitCount, 0, "999"},
		{1234567, model.UnitCount, 0, "1,234,567"},
		{10, model.UnitBitsPerKey, 0, "10 bits per key"},
		{1, model.UnitHours, 0, "1 hour"},
		{12, model.UnitHours, 0, "12 hours"},
		{32, model.UnitMiBPerSecond, 0, "32 MiB/s"},
		{1, model.UnitSeconds, 0, "1 second"},
		{30, model.UnitSeconds, 0, "30 seconds"},
		{256, model.UnitMiB, 4, "1/4 of the memory limit, or 256 MiB when there is no memory limit"},
	}
	for _, c := range cases {
		if got := fixedCell(c.amount, c.unit, c.divisor); got != c.want {
			t.Errorf("fixedCell(%d, %s, %d) = %q, want %q", c.amount, c.unit.ProtoName(), c.divisor, got, c.want)
		}
	}
}

func TestTheGoExpressionOfAFixedValueIsInTheBaseUnit(t *testing.T) {
	cases := []struct {
		amount uint64
		unit   model.FixedUnit
		want   string
	}{
		{7, model.UnitBytes, "7"},
		{16, model.UnitMiB, "16 << 20"},
		{12, model.UnitHours, "12 * time.Hour"},
		{32, model.UnitMiBPerSecond, "32 << 20"},
		{30, model.UnitSeconds, "30 * time.Second"},
	}
	for _, c := range cases {
		if got := fixedGoExpr(c.amount, c.unit); got != c.want {
			t.Errorf("fixedGoExpr(%d, %s) = %q, want %q", c.amount, c.unit.ProtoName(), got, c.want)
		}
	}
}

func TestEmitEmptyBundle(t *testing.T) {
	got, err := Emit(&model.Bundle{})
	if err != nil {
		t.Fatalf("Emit empty bundle: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("Emit empty bundle returned %d files, want 0", len(got))
	}
}
