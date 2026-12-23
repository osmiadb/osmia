package queryprocessor

import (
	"context"
	"log/slog"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

func auditUses(ctx context.Context, l *logging.Logger, s authz.Subject) {
	as := s.ForAudit()
	l.Debug(ctx, "audit", slog.Any("subject", dberr.IdentOf(as)))
	_ = dberr.NewMsg(0, dberr.Sprintf("sub=%s", s))               // want `is not the data of a value`
	_ = dberr.NewMsg(0, dberr.Sprintf("sub=%s", s.CatalogText())) // want `is not the data of a value`
	l.Debug(ctx, "m", slog.String("sub", s.CatalogText()))        // want `is not the data of a value`
}
