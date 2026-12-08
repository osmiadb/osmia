package halt

import (
	"context"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
)

type Halter struct{}

func (*Halter) Stop(ctx context.Context, err error) error { return err }
func Record(err error) events.Record                      { return events.Record{} }
