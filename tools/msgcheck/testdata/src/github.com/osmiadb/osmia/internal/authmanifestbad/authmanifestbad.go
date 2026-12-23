package authmanifestbad

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/authmanifest"
)

func badUses(ctx context.Context, l *logging.Logger, s authmanifest.SecretText, ev authmanifest.EnvVarName) {
	_ = dberr.NewMsg(0, dberr.Sprintf("sec=%s", s))       // want `is not the data of a value`
	_ = dberr.NewMsg(0, dberr.Sprintf("sec=%s", s.Raw())) // want `is not the data of a value`
	l.Debug(ctx, "m", slog.Any("sec", s))                 // want `is not the data of a value`
	l.Debug(ctx, "m", slog.String("sec", s.Raw()))        // want `is not the data of a value`
	raw := s.Raw()
	_ = dberr.NewMsg(0, dberr.Sprintf("sec=%s", raw)) // want `is not the data of a value`
	badErr := fmt.Errorf("sec=%s", raw)               // want `is not the data of a value`
	_ = dberr.Internal(badErr)                        // want `is not the data of a value`
	_ = dberr.NewMsg(0, dberr.Sprintf("missing env %s", dberr.IdentOf(ev)))
}
