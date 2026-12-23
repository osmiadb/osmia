// Package authz is a stub of internal/queryprocessor/authz.
package authz

import "github.com/osmiadb/osmia/internal/format/keyspace"

type TokenDigest struct{ sum [32]byte }

func (d TokenDigest) Sum() [32]byte { return d.sum }

type Credential struct{}

func (Credential) FenceCaller() (keyspace.FenceCaller, error) { return keyspace.FenceCaller{}, nil }

type Subject struct{ s string }

func (s Subject) CatalogText() string { return s.s }

func (s Subject) ForAudit() AuditSubject { return AuditSubject{s: s.s} }

type AuditSubject struct{ s string }

func (a AuditSubject) String() string { return a.s }

func (a AuditSubject) IdentName() string { return a.s }
