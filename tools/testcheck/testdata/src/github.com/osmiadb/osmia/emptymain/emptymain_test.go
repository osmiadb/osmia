package emptymain

import "testing"

func TestMain(m *testing.M) {} // want `TestMain does not call`

func TestA(t *testing.T) {}
