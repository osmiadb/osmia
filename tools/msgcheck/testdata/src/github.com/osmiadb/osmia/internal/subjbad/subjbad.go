package subjbad

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

func badUses(ctx context.Context, l *logging.Logger, s authz.Subject) {
	_ = dberr.NewMsg(0, dberr.Sprintf("sub=%s", s))               // want `is not the data of a value`
	_ = dberr.NewMsg(0, dberr.Sprintf("sub=%s", s.CatalogText())) // want `is not the data of a value`
	l.Debug(ctx, "m", slog.Any("sub", s))                         // want `is not the data of a value`
	l.Debug(ctx, "m", slog.String("sub", s.CatalogText()))        // want `is not the data of a value`
	text := s.CatalogText()
	_ = dberr.NewMsg(0, dberr.Sprintf("sub=%s", text)) // want `is not the data of a value`
	l.Debug(ctx, "m", slog.String("sub", text))        // want `is not the data of a value`
	badErr := fmt.Errorf("sub=%s", text)               // want `is not the data of a value`
	_ = dberr.Internal(badErr)                         // want `is not the data of a value`
	_ = s.ForAudit()                                   // want `may be used only in internal/queryprocessor`
	_ = authz.Subject.ForAudit                         // want `may be used only in internal/queryprocessor`
	var a authz.AuditSubject
	_ = authz.AuditSubject(a) // want `is made only in its own package`
}
