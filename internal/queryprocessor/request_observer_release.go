//go:build !osmiatest

package queryprocessor

import (
	"context"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

func observeRequest(context.Context, *account.Request) {}
