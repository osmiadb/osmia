// Package jose is a stub of internal/queryprocessor/auth/jose.
package jose

import "time"

type UnverifiedJWT struct{ raw string }

func (j UnverifiedJWT) Issuer() (string, bool)  { return j.raw, true }
func (j UnverifiedJWT) Exp() (time.Time, error) { return time.Time{}, nil }
