package harness

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func mustInterval(text string) timeval.Interval {
	iv, err := timeval.ParseUnitInterval(text)
	if err != nil {
		panic(err)
	}
	return iv
}
