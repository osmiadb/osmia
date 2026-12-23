// Package authmanifest is a stub of internal/queryprocessor/authmanifest.
package authmanifest

type SecretText struct{ s string }

func (s SecretText) Raw() string { return s.s }

type EnvVarName struct{ s string }

func (e EnvVarName) String() string    { return e.s }
func (e EnvVarName) IdentName() string { return e.s }
