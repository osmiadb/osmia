package metrics

import (
	"slices"
	"strings"
	"testing"

	genmetrics "github.com/osmiadb/osmia/internal/gen/defs/metrics"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

func TestMemoryMetricLabelsMatchUsers(t *testing.T) {
	desc := genmetrics.OsmiaMemoryBytes.Description()
	_, tail, ok := strings.Cut(desc, "`use` is ")
	if !ok {
		t.Fatalf("osmia_memory_bytes description missing label list: %q", desc)
	}
	var gotLabels []string
	parts := strings.Split(tail, "`")
	for i := 1; i < len(parts); i += 2 {
		gotLabels = append(gotLabels, parts[i])
	}
	var wantLabels []string
	for u := range memlimit.Users() {
		r := u.Rule()
		if r.Counted {
			wantLabels = append(wantLabels, r.Name)
		}
	}
	if !slices.Equal(gotLabels, wantLabels) {
		t.Fatalf("defs/metrics.txtpb osmia_memory_bytes labels = %v, want %v", gotLabels, wantLabels)
	}
}

func TestObserveMemoryExportsCountedUsersOnly(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 512 << 20},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewRegistry(func() uint64 { return 0 }, tc.budget)
			if err != nil {
				t.Fatalf("NewRegistry: %v", err)
			}
			if got := scrapeLine(t, r, `osmia_memory_bytes{`); got != "" {
				t.Fatalf("before ObserveMemory, got %q, want no series", got)
			}
			b := memlimit.NewBudget(tc.budget)
			ObserveMemory(r, b)
			var accts []*memlimit.Account
			want := map[string]int64{}
			var val int64 = 100
			for u := range memlimit.Users() {
				rule := u.Rule()
				a := b.Account(u)
				a.Add(val)
				accts = append(accts, a)
				if rule.Counted {
					want[rule.Name] = val
				}
				val += 17
			}
			for u := range memlimit.Users() {
				rule := u.Rule()
				prefix := `osmia_memory_bytes{use="` + rule.Name + `"}`
				got := scrapeLine(t, r, prefix)
				if rule.Counted {
					line := prefix + " " + formatInt(want[rule.Name])
					if got != line {
						t.Errorf("series %q = %q, want %q", rule.Name, got, line)
					}
				} else if got != "" {
					t.Errorf("uncounted user %q leaked series %q", rule.Name, got)
				}
			}
			for _, a := range accts {
				a.Close()
			}
			for name := range want {
				prefix := `osmia_memory_bytes{use="` + name + `"}`
				if got := scrapeLine(t, r, prefix); got != prefix+" 0" {
					t.Errorf("after Close, %q = %q, want 0", name, got)
				}
			}
		})
	}
}

func formatInt(n int64) string {
	var buf [32]byte
	i := len(buf)
	if n == 0 {
		return "0"
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
