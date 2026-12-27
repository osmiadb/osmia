package workmeter_test

import (
	"fmt"
	"math"
	"os"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

type fatalAbort struct{}

type fakeTB struct {
	testing.TB
	failed bool
	fatal  string
	logs   []string
}

func (f *fakeTB) Helper() {}

func (f *fakeTB) Logf(format string, args ...any) {
	f.logs = append(f.logs, fmt.Sprintf(format, args...))
}

func (f *fakeTB) Fatalf(format string, args ...any) {
	f.failed = true
	f.fatal = fmt.Sprintf(format, args...)
	panic(fatalAbort{})
}

func (f *fakeTB) Failed() bool { return f.failed }

func runCheck(unit string, s workmeter.Sizes, b workmeter.Bound, measure func(n int) uint64) (ft *fakeTB) {
	ft = &fakeTB{}
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		if _, ok := r.(fatalAbort); !ok {
			panic(r)
		}
	}()
	workmeter.Check(ft, unit, s, b, measure)
	return ft
}

func TestCheckValidatesInputs(t *testing.T) {
	cases := []struct {
		name  string
		sizes workmeter.Sizes
		bound workmeter.Bound
	}{
		{name: "zero small", sizes: workmeter.Sizes{Small: 0, Large: 10}, bound: workmeter.Flat{Slack: 1}},
		{name: "negative small", sizes: workmeter.Sizes{Small: -5, Large: 10}, bound: workmeter.Flat{Slack: 1}},
		{name: "equal sizes", sizes: workmeter.Sizes{Small: 10, Large: 10}, bound: workmeter.Flat{Slack: 1}},
		{name: "large smaller than small", sizes: workmeter.Sizes{Small: 10, Large: 5}, bound: workmeter.Flat{Slack: 1}},
		{name: "nil bound", sizes: workmeter.Sizes{Small: 1, Large: 10}, bound: nil},
		{name: "zero proportional factor", sizes: workmeter.Sizes{Small: 1, Large: 10}, bound: workmeter.Proportional{Factor: 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			ft := runCheck("op", tc.sizes, tc.bound, func(int) uint64 {
				called = true
				return 1
			})
			if !ft.failed {
				t.Fatalf("Check(%+v, %T) passed, want fatal", tc.sizes, tc.bound)
			}
			if called {
				t.Fatalf("measure was called for invalid input (%+v, %T)", tc.sizes, tc.bound)
			}
		})
	}
}

func TestCheckFlat(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	passCases := []struct {
		name  string
		small uint64
		large uint64
		slack uint64
	}{
		{name: "equal", small: 5, large: 5, slack: 0},
		{name: "decreasing", small: 10, large: 3, slack: 0},
		{name: "at slack", small: 5, large: 7, slack: 2},
		{name: "zero small within slack", small: 0, large: 2, slack: 2},
		{name: "overflow safe max uint64", small: math.MaxUint64 - 1, large: math.MaxUint64, slack: 1},
		{name: "overflow safe max slack", small: math.MaxUint64 - 1, large: math.MaxUint64, slack: math.MaxUint64},
	}
	for _, tc := range passCases {
		t.Run("pass/"+tc.name, func(t *testing.T) {
			ft := runCheck("reads", sizes, workmeter.Flat{Slack: tc.slack}, func(n int) uint64 {
				if n == sizes.Small {
					return tc.small
				}
				return tc.large
			})
			if ft.failed {
				t.Fatalf("unexpected fatal: %s", ft.fatal)
			}
			wantLog := []string{fmt.Sprintf("reads: n=%d -> %d, n=%d -> %d", sizes.Small, tc.small, sizes.Large, tc.large)}
			if !slices.Equal(ft.logs, wantLog) {
				t.Fatalf("logs = %q, want %q", ft.logs, wantLog)
			}
		})
	}

	failCases := []struct {
		name  string
		small uint64
		large uint64
		slack uint64
	}{
		{name: "exceeds slack by one", small: 5, large: 8, slack: 2},
		{name: "zero small exceeds slack", small: 0, large: 3, slack: 2},
		{name: "overflow safe failure", small: math.MaxUint64 - 2, large: math.MaxUint64, slack: 1},
	}
	for _, tc := range failCases {
		t.Run("fail/"+tc.name, func(t *testing.T) {
			ft := runCheck("reads", sizes, workmeter.Flat{Slack: tc.slack}, func(n int) uint64 {
				if n == sizes.Small {
					return tc.small
				}
				return tc.large
			})
			if !ft.failed {
				t.Fatalf("Check passed for small=%d large=%d slack=%d, want fatal", tc.small, tc.large, tc.slack)
			}
		})
	}
}

func TestCheckProportional(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	passCases := []struct {
		name   string
		small  uint64
		large  uint64
		factor uint64
	}{
		{name: "equal", small: 10, large: 10, factor: 1},
		{name: "decreasing", small: 10, large: 5, factor: 1},
		{name: "at bound", small: 20, large: 240, factor: 12},
		{name: "overflow wraps below large", small: math.MaxUint64, large: math.MaxUint64, factor: 2},
		{name: "overflow exact high bit", small: 1 << 63, large: math.MaxUint64, factor: 2},
	}
	for _, tc := range passCases {
		t.Run("pass/"+tc.name, func(t *testing.T) {
			ft := runCheck("gets", sizes, workmeter.Proportional{Factor: tc.factor}, func(n int) uint64 {
				if n == sizes.Small {
					return tc.small
				}
				return tc.large
			})
			if ft.failed {
				t.Fatalf("unexpected fatal: %s", ft.fatal)
			}
			wantLog := []string{fmt.Sprintf("gets: n=%d -> %d, n=%d -> %d", sizes.Small, tc.small, sizes.Large, tc.large)}
			if !slices.Equal(ft.logs, wantLog) {
				t.Fatalf("logs = %q, want %q", ft.logs, wantLog)
			}
		})
	}

	failCases := []struct {
		name   string
		small  uint64
		large  uint64
		factor uint64
	}{
		{name: "zero small rejected", small: 0, large: 0, factor: 2},
		{name: "exceeds bound by one", small: 20, large: 241, factor: 12},
		{name: "near max uint64 fails cleanly", small: (1 << 63) - 1, large: math.MaxUint64, factor: 2},
	}
	for _, tc := range failCases {
		t.Run("fail/"+tc.name, func(t *testing.T) {
			ft := runCheck("gets", sizes, workmeter.Proportional{Factor: tc.factor}, func(n int) uint64 {
				if n == sizes.Small {
					return tc.small
				}
				return tc.large
			})
			if !ft.failed {
				t.Fatalf("Check passed for small=%d large=%d factor=%d, want fatal", tc.small, tc.large, tc.factor)
			}
		})
	}
}
