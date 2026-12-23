// Package keyspace is a stub of internal/format/keyspace.
package keyspace

import "github.com/osmiadb/osmia/internal/opt"

type FenceCaller struct {
	tokenName  opt.Val[string]
	issuerName opt.Val[string]
	subject    opt.Val[string]
}

func (c FenceCaller) TokenName() opt.Val[string]  { return c.tokenName }
func (c FenceCaller) IssuerName() opt.Val[string] { return c.issuerName }
func (c FenceCaller) Subject() opt.Val[string]    { return c.subject }
