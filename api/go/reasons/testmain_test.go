package reasons

import (
	"os"
	"testing"

	"github.com/osmiadb/osmia/api/go/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }
