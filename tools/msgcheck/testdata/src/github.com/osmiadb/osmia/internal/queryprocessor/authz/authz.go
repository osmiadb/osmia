// Package authz is a stub of internal/queryprocessor/authz.
package authz

type TokenDigest struct{ sum [32]byte }

func (d TokenDigest) Sum() [32]byte { return d.sum }

type Subject struct{ s string }

func (s Subject) CatalogText() string { return s.s }

func (s Subject) ForAudit() AuditSubject { return AuditSubject{s: s.s} }

type AuditSubject struct{ s string }

func (a AuditSubject) String() string { return a.s }

func (a AuditSubject) IdentName() string { return a.s }
