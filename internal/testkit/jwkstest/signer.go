package jwkstest

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
)

// Deterministic test-only PKCS#8 private key fixtures stored without PEM
// headers. They are never used outside test code.
const (
	fixtureRSA1024    = "MIICdgIBADANBgkqhkiG9w0BAQEFAASCAmAwggJcAgEAAoGBAKk9dSIRh3mPtUVDWBFDWO4rrHkF4gV1Y1ixvfxPPlrfioFqT8F7qPbFUiWGfi0uVLLKwB06crppM5BUAz0iBTqw+WcytYFoF6jEDI4fxk9v6UqFRAc3JvUb0DdEsIr/12x2aFFayvp00psq265/5PfMLq5/IYkuyjTWdeLcX91pAgMBAAECgYAJ7zCcAlloelYSrcRSpxhmSqwCIqVE2sItJ6nWULSBUxPnSt1Jpz+g1K5gw4dOkaSpJhum25J2fMxpEXVrNj8GPXJWpH8mXXOIznpFwId6k1z2Zh/OloauAj3W8hstS/q5rgfks3sZuWMg3qOVfGUCvvbnxbRdmfgJ3mf8h+hmzQJBAOAZJHAcLKOgCm04rtDnblowGfj36dXE+4SmiixJXAEa351RVdPzdVox0zeethYOAXJ89PFyHqT8XZk2HuMUkncCQQDBVRvGiffljAfhGoc3GTuH0BjaJEXzbpU+zPdMCLqYyZ2iN9+vlLHbSWPQmrl2hE254B/cEQSRjBrR2sD8ficfAkEAzu+orDX4KqiQuEcNdy8ewf2FHlif/5zEvbukAD1Fzmdocrc20GASz9UOvF+8uST5xSUKcyL0lVnNfLtzTjIjBQJAItMOzsN5aNrBbJXXt2APLhaY82pHQ2Mu9QH8pbCI1A61G0xPOZRiOSrOFPxZ3fRU/99UPdK+7Oy8xAJQcurSZwJAcr3j+V3on9tMzMO8svQBCUCeP7T6VBTPk1QqHuMNoY2fvJ9Fa+F5NSLfazLcvkc/TLE+PDB7UB/oQkVYmyZvqg=="
	fixtureRSA2048    = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCrmEd+XRlf4QOe8+zXX63/Du5bAu3f0uuXlW7UJ+6QWtUXcNh7zS3JnD653y8VYd3UMEw8/RJBKTEZW9VvJHXaCdwD/J9xuo4O9UcDM1vWqVdyp2QULdYOo0iAkS07EGSZ7wrxUCIFSyYoIVSiMae9FOiFtSR0n6s4Vd9D0rAWNNH006NCxgh+iCgd6tF+s+mvXuXhMEaV1wNDPMw9FkEEkHa89TqyoIyVXH9kFBOyHH7RCNseY07dGCaKzAiDRHW+k+mSB1DU+IIgJFkTJLy/ot6d10aiZnYfPsiDSzccTSJwt4QWXGgC1QN1vQcWOxo8RrB8Skf2HwA3bGYvcsiRAgMBAAECggEAOSXppZ2W/lYf0Rf26JHOjpQn8PqsQ29pFB5p/1FfRAdkUb688ppWZf9Z6qh4c1wZN3pwYZ19L2NrHUF292GCuH+xHUjMx2E0v6mToW7A5uCWJbK3A3tyf4SE+IChOjsO7i9tCwo/kljBV/slxzDXZwMoH6PBBPBKY2RCC8IG8BXSZFWfMoAlrI67AxiRnKqa8OQBgsBEBC6WlWFZMnb0b64pmp2eOBdBfnrVOcGa36x+FRbYQx9BJjAWt86IxPzhuDE8a9TlCq41wPPpv9VOD92GEXqlnDaFFx4Y+OLksV8R7vpcXBsXHmjgUaPrSRlO7Iwu5pVuFJ/56ANz+ilCuwKBgQDDSM41hrMmy2r3tA7b1ZSd6ZO+UHAI3o/OC7L+dbRclLvfQc3MG9IJ9RvE4vkrghVowuSSYbWi+9QD8QBVtvvWhZqiS9AKSW3KhKFJ0MmHeEC+5uvj9x21ISO+XBtIFxiGekGpRrpLhy4PMfhpvAKbXb+KiLSDU6GDUmoX4qABJwKBgQDg8fXSsf0fX5yL0A1Fa4UMaFIvKagomUZFtsYW2hIPnXRdY/+nzk7VsWEHBDlahGydMbja+Q1yNDW6NBF9ePLGp3RLlXbRcvkKJz3l43ybduzcCHk9NW/atl6kzd4fuilCCvh/oZwae7X7ZUrMsJ1IC1w4oeg/2IS95uMkcz6LhwKBgER0N/yhXBlkQvnTf0XmR3NXVnfnAG7LfYNPrI3wOqodZQHssjQzKFxfND2/BnMO5WxUrQT3BVG9juNWzrQ9MWhQaxUrGCES/k54UYVrj8lSCPgiQFwn2p0Modfvt4x8tBcnse6hoVoqZ6Xh8V83DX7izOrF4ukKHtrGv/PheA8PAoGBAKMfM3l/8yPeLOLCk+0khE40FGz5E2WliO0jFtEZgIFsWCclTg69MDQMtmTlLkYyw6TWmsvIUXTg4ZlPCuPnYn6mjlIFaC2I54nyXROpfQIsIqWJS4oUhzGekFGIrKxrTmIDHKNJaa9WyOguUyjOZrAI9O5okshB1jj0BwG2xMNfAoGAN17X/9O9HYzHwuyjrWVY3db8+GQ+GP/LqIj7TLipC0vEer4E5OB7SpuXHxLDp3/xhEqC2j0H//n4edmpR83FX9Jzh/kCoEdZEXS1J+T8o69DQCA4y0g7Ultzr8SQvvKkgSiyuxNLWOOuNaX7ISjLvw24xWblQAbhZlqMrIySdWc="
	fixtureRSA2048Alt = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCt8ZSKNCFtyjJ3Fsm8Gu+oJRe4QA6SBwEZMKrid6bUbtG+ovGd6G1SUS1QTpr4kE7q9LTHXPfmLCgLwgeu8H+0Dnxkl+F3tmmF6PST3LNIm0EGPVjNSwBtS5OmzUSPEMgAWf2XUkczkseDOxvuA5j0Aa0CzimJumtdE01Q5TzmpCVgqGcSaetHIMMHL5q6tc7xt1nvKN/dJKt/mMfsQHdo1wVvKhCOZtSsZ9cJ8v5YA/EQ0TOuOH23M/IXgb4xCQI1fmQoDqwkAGPddbS6jKGoMzcpcIqmFR9ML8HzG7F6LKqKdNv2oXfwQnsZF9y7uwNNQuG3Hs3h3n8fw4ReDYfJAgMBAAECggEAApYhhc6Roq7Lgk7R8BycbK0khaZaMRyujP/WwqhR0D3Xm5STsCvpGDzBxjxs/H401jSOTZqZyw/kBoy7jYPg+j3u5pYFkcCiIA4fOOWiutUoKd4WqHLRjk594xCRUOlIeAzegvYDvgYUNmTWHPtrtlEiD/Ud1AD0IL2tPCM0fR90bG2OY8DuRs2nY5kPh8t2KRM8qjU/xoQdDEmmKHP7j8Dc0gs8/IRHtM2jhltWMzOoQ5FE3SbqrVRkrSVlyPe4nmEXqUID4Q7LaLSHL+8ksgvYSfYKNobsjDOzMd8GoqHtopsDckqahMDuFOAZqgEO+lnGLsTbQij/KF56/Wn9owKBgQDlzT2S7s3IXufAO0NbqRTEru+vha2pRrLNCJ1PyhihbWUr1s8V2sg7SpLCB4OGLRSP/qzgPz0grFxFcA0lsmMpOiZr2mw/wl5kNZ5m/HzMLdc6XslFP17Yn+c4ZCpCJ+9nG3b0Ty9vojVHg4KB6tTHBIy1//Q9FYVksAEiEJ6OZwKBgQDBxh+dBbWcNmTUwhW4FGO2MAYf+/VfXiAFgGM/45ipQusyixLcSv7R1ysHnPBO6fRhJKdMn8UpOdja4PeRsy+cRaHHFiigYGewMHYAhNaIEDfo4KI77S2Fjmbn+tq1rtLucQ3qdrOgLqwtdkZFpC6dHMZRZsUoG79XSV520hn6TwKBgGdnrVdaobqSChKUGEE8mh3O4gfHTVeoeniMcc0fkWnCQg4yAMlCw2r6qYMpwmM0EdahsMTPcAAtzu9n9mKKHNjGU9egV6lxGuxYvEh3QOjXj8uyLzs7wsATZAYZ/HH8alupHiPdJelDwlnFsYooU0qin3aeEBcUggvGrxvXAqHtAoGAdy9bhoNafyjdwBdYsI6p/gdv3QBmnjAQ1hFv+n4NCh8E92OfSCxAq+UCrH4VORShoZaf6HtlE8Rm48n3vIBQSnhx1ziD6JEjdbV4/zy1j58aJHz2jJGHrFw4Y3tiRtmvF8Yl3w7/0QikEpprAq7HlQ9709m4bsESYafZGJCGNfUCgYEA4+M1/zhcAisd23naEbKO9FGPgckc3AcvHkk2+4IdHQeDGv5qd6+9smaYIVPWrQTjgIhgmpuuyeQbITuZquzmqSlIjzBL6FFu/Xt4dohP2Cwt4rSp5X/SqGT2XOGzTwMKOD8E66PXiKwgw7MCsNqq8VGYqiebAMWXn5niw/E95qY="
	fixtureRSA3072    = "MIIG/gIBADANBgkqhkiG9w0BAQEFAASCBugwggbkAgEAAoIBgQCvIIVtml74aw/9rNrPtipOZtnlWc5OyGACbFR//VDefL4PcM0N5iZolqThatDoQCAzFTXPojT72fE0oBEm51HIY0V5uU7o/fq2BK9VOipEVmH9S1S47gZ/qUFvpkxpKPmEea0kSLYAJwmg/VZMqft7RZsSKLIYa12DdtMiZtUZNRmRI4hQ/yBkUjVFThWoYLmppKlLiTn76itvfUF6S47c3ZyBEafent2r1GV3y49cDNhD+Bet0SHHstOmLZQoxOUJ49OvJ7x/+eQhiwlXEYNLvOaZlzY0ll7fXd4jqsmiqoCRjTqeUY0abdgT/dqRhLIh1YjffM0NiO3GpqiWW8fIKXFa+8TvWeLyxemjsIPQblsLgF+kAzmDPF4/g3noJsZ8cCPza+r3QRkPlc5f37nGAfVxASxuzxHoUHI5ivMm5GMuXvB/Iz81jaA/iYuAVRHQYLlHKzhfOiMwZP79gBV656SVAgwzxbLrIL+nlSfSm+nydRehQkjL2py/7zf0M4ECAwEAAQKCAYAG86IIR0P01X8lgTqQWzlTsmZ84bM8UlzpS7aQ/BO9OTNsNnyVTCkDJtO1tQFE7uK4VGO18cjrpGucPKxhoHYRH8uuuMnmmspcdlQlbHEoFEvAe8CJtL0iTSwxS+cll4BMH25djdtXpzUNJHFMCsVWT92He4ESUhS8trdL2swju4VfywrKuE3nXZIKxb47WFeWYdhsjK52DwYZX139hklOACgJwZMp1aGUBBLhDf4LV+Ev1YXPGwmdvT4EjzOd6K7kBN5OcLtyk+eK8grAvr5VRhL5LXSIQjldW0xh3ySLKjc99MeCKzHweGr7RecZOdl6WdSzh/yDi2KLfVVK9EOm3SLmT01r8JuBMMBPlw+bbuEBcqvJSiRQ0SdKJCYqLkR/RB2GLizn9BRem4ZkFQ2w/prfg9mo5kMz0p8v8MtO8ERtv2p3WQBP1YxejN5VnGF9TkHXvQ8V15PeTDWMjYZOPYmpoMyUlX8pQUNTzh2h6AX/taM9Bp9pbuFcUZ23RIcCgcEAz44QJcMw8PeI+0jjIqx1IQ12h4NRrKowiXUQxzVzeHArRvM6waeW0pSMxFaVmRMM855PE3G4rWjKctR5o7oJeVVMWVcnjxPFFVO3eKQdHMJVh8afyLezbOKzpdrJJYcEONBWJCQpsb6eeeteOUzfuCkypvWxuQqBupm03X9s9n5Te4M7xtMbBF4X+E97yRdZfBw8Z/b1MIih5gKkg1Le1iN0rZwKsJD+3V6FZ76YOKzCO8Zv+yJ2jM/LbU0gOc/HAoHBANgAzvhwUMfNpgBEDHGNvO6RsfofiHPGCXmdQMXyH0YmN/MqtQe+w5X/CYI+rYNMVGtxOvE4yL+WjzD/a/rLNegEPRJaGX1mGooF2ikkZH0CbUymli+ijWwpiTZGsstW6/wGETAXSDiSJILhfuadstXGqt11MrPOsFk53PD7gkd3lya+wP6gX/ClWh3flu0MHTmTWDdvBwSCypCv0CTBCAXbqoyTGp4DehGOBAWJ9X9M5R6uwicliO3g93v3KQJydwKBwQC70+gxBE9KAfjozrEeM8tbuf9F60UCaJG8E0C3xltU5s2DS6IkljEbKGurUl/XQzI5VU5iXkuuQmLTQA1EaZshPlv1jbWy+UUlY7lpZ7sgx4z3bnwy/GtXYmEI+tGFMIZVk9QgqMlCnSp1UtbWLAdZdY7tIPNQbX2xDGBtAl/tQazy3XQ/HdQZQ72VbPispoDInBTeUNLatQsuR73xShF24Gc6pTfXSaAbXOqFVCoVP+IWjiHQtwNpsrJ5m45KQwkCgcEAxp0vsodr79yrqBDqNDu1HtS/BxOZn4LYUYgD+D9i/FjGF4UMgnupUjH5J1bEqzczZLvwC8A/7tLdBZvHSQsznQzQryBD0edhvcoVyMDa2YuyvslqzZA1Y+Bpd4vYeVqKkOlvQn4V/VZ71hDMY/dbanBLymgqX+VMiC7Jdph9OYPAa3L4+Oi0bw1L6K4gFAWQldFjS01+8WnmItZWmIUaAHD0yF+3GNZvltaz4ffx0cT95JGimuZLmxfB2K3yenqPAoHALs+2SZStyBr5mnl0LRxyCIFh+bGGsnjgf4MFg16hbg+7hUweU4C1WcHYvE89Uu1gykf41G2MdlAI4wcm2JHEODJkyE1NCatT5Uj2O8DQxKZ8oS+TMSpanzXzXIL0kBFjOQwZMNh6ClHNoXdgNmSFS26zSQekWmKkrc3rWw4jU6LaGo12ChZYq6imJdzRC9Qu9grFFEPTzMolSIYhHvCMASX4wDM46bg8xyhU9FBoM7K4/YCZravy3l1WvO8wfaqv"
	fixtureRSA4096    = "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"
	fixtureP256       = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgf7+x0An9Xl5+7T2fEYXzDYkHQYiYYa8ozSE1kseST1qhRANCAARdKPwuAanX3tj5HdWbEWnjuEduVfn/9jmlxFwxuOWpse/5iIzJDJ9g4U1EDS86xXJmTSWMaRAmNDOTMgXgCXdO"
	fixtureP256Alt    = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgwQAy+/PMkSgDeXGhpUX40vmpxZ6ccizOV8fEUmmyuwqhRANCAATJXx/fFjgs9Qfe1fE8sZPk73mxBpEqexNFkiSaPC+CsiKUb2AR7jgg1FjS5OsMnbTPIzDcJOskmJ0iujxABhf0"
	fixtureP384       = "MIG2AgEAMBAGByqGSM49AgEGBSuBBAAiBIGeMIGbAgEBBDCG07RMlWD95QC1BPFHSyZZU5rJqpJZ13Lb+UnnN9uD/bb1sHCyrCs8CmKR7BEdFbehZANiAAQknq+3bAwmQspbd+UnWf9TK/DhDyESfTyLafHlgJfeXnvXpvUX8u5v2kz1ZhyfOdeLduXV9HOgzpKJFeIgyimoAQ1mreVdCyDq1bLmTSlwyNLkFbkICPAGOVf1yEqsQp4="
	fixtureP384Alt    = "MIG2AgEAMBAGByqGSM49AgEGBSuBBAAiBIGeMIGbAgEBBDBgjuv7tbseKUp700h8SqTOuLgKy00sYR31DkB8Bna8X0g2Yjawt+o0bm5geD8Qv6WhZANiAASnRw2rUWRdzYsKunHUK6VbACh8+aCEuDKa+vxHeHhwlm1iKLX4dV89+vI94JWVUYkhBxWcHP2VX8g9/41lD4wshQPyi8VBTP1U2NZfZegU8d6X16VTgfq+wT1o81lzZ9E="
	fixtureP521       = "MIHuAgEAMBAGByqGSM49AgEGBSuBBAAjBIHWMIHTAgEBBEIBP+Jbo1/jOJbBKZcChXIqbeokiixKuPzY7rjIkyn+jwITWgh8/1k6n0Czt7Ld/2kMlcJ5W5JTsgySKjSowXUU+D+hgYkDgYYABAGqwglN5esVP+sHBNY7tFoHbrJY2ZkJzfvCY3O4ifSyxhhz9jzciM3W4uBA4nGqNeyA33UujlAXm3OmHOctae/kcwGPhEzcsZHN6qL0Xolvb9YLDmrrvclDPmE9rrIluiOAU1Jh102FAZljIzC/Sc477pPCeG/MYX7m7+uykbwvkRCKjg=="
	fixtureP521Alt    = "MIHuAgEAMBAGByqGSM49AgEGBSuBBAAjBIHWMIHTAgEBBEIA2wGyVnAJfsFzogaFQZtaXAa4HcIBbafZdik1fWANB55/7ew8Ji5TaEfLnkbALSrMVE2AMyjB7ZgMc549eLbnarOhgYkDgYYABAGm1Mp1laVymAM0wXuxqLK8GKSoD6cKNA9z69rNRwu16ew3tgMkBgQlvuqDFAXrs6DS2d1ufLUN7751ijOzKxiOWwBMSqniWaVyGey477XISZP6ldid0Yf2Iya9v8m9ByhpbJJUaPXkJt+XMcY9Sa4d0GDc2nE5i+wvDlQNZe4O70zplg=="
)

// SigningKey holds a deterministic test private key together with optional JWK
// metadata fields.
type SigningKey struct {
	rsa    *rsa.PrivateKey
	ec     *ecdsa.PrivateKey
	kid    opt.Val[string]
	alg    opt.Val[string]
	use    opt.Val[string]
	keyOps opt.Val[[]string]
}

// RSA1024 returns the deterministic 1024-bit RSA negative test fixture.
func RSA1024() SigningKey { return mustLoadRSA(fixtureRSA1024) }

// RSA2048 returns the deterministic 2048-bit RSA test fixture.
func RSA2048() SigningKey { return mustLoadRSA(fixtureRSA2048) }

// RSA2048Alt returns a second deterministic 2048-bit RSA test fixture.
func RSA2048Alt() SigningKey { return mustLoadRSA(fixtureRSA2048Alt) }

// RSA3072 returns the deterministic 3072-bit RSA test fixture.
func RSA3072() SigningKey { return mustLoadRSA(fixtureRSA3072) }

// RSA4096 returns the deterministic 4096-bit RSA test fixture.
func RSA4096() SigningKey { return mustLoadRSA(fixtureRSA4096) }

// P256 returns the deterministic P-256 ECDSA test fixture.
func P256() SigningKey { return mustLoadEC(fixtureP256) }

// P256Alt returns a second deterministic P-256 ECDSA test fixture.
func P256Alt() SigningKey { return mustLoadEC(fixtureP256Alt) }

// P384 returns the deterministic P-384 ECDSA test fixture.
func P384() SigningKey { return mustLoadEC(fixtureP384) }

// P384Alt returns a second deterministic P-384 ECDSA test fixture.
func P384Alt() SigningKey { return mustLoadEC(fixtureP384Alt) }

// P521 returns the deterministic P-521 ECDSA test fixture.
func P521() SigningKey { return mustLoadEC(fixtureP521) }

// P521Alt returns a second deterministic P-521 ECDSA test fixture.
func P521Alt() SigningKey { return mustLoadEC(fixtureP521Alt) }

func mustLoadRSA(b64 string) SigningKey {
	key, err := parseFixture(b64)
	if err != nil {
		panic("jwkstest: " + err.Error())
	}
	pk, ok := key.(*rsa.PrivateKey)
	if !ok {
		panic("jwkstest: fixture is not an RSA private key")
	}
	return SigningKey{rsa: pk}
}

func mustLoadEC(b64 string) SigningKey {
	key, err := parseFixture(b64)
	if err != nil {
		panic("jwkstest: " + err.Error())
	}
	pk, ok := key.(*ecdsa.PrivateKey)
	if !ok {
		panic("jwkstest: fixture is not an EC private key")
	}
	return SigningKey{ec: pk}
}

func parseFixture(b64 string) (any, error) {
	der, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, err
	}
	return x509.ParsePKCS8PrivateKey(der)
}

// WithKID returns a copy of k with JWK "kid" set.
func (k SigningKey) WithKID(kid string) SigningKey {
	k.kid = opt.Some(kid)
	return k
}

// WithAlg returns a copy of k with JWK "alg" set.
func (k SigningKey) WithAlg(alg string) SigningKey {
	k.alg = opt.Some(alg)
	return k
}

// WithUse returns a copy of k with JWK "use" set.
func (k SigningKey) WithUse(use string) SigningKey {
	k.use = opt.Some(use)
	return k
}

// WithKeyOps returns a copy of k with JWK "key_ops" set.
func (k SigningKey) WithKeyOps(ops ...string) SigningKey {
	k.keyOps = opt.Some(slices.Clone(ops))
	return k
}

// RSAPrivateKey returns the underlying RSA private key, or nil for EC keys.
func (k SigningKey) RSAPrivateKey() *rsa.PrivateKey { return k.rsa }

// JWK represents one public key entry in a JWKS document.
type JWK struct {
	Kty    string   `json:"kty"`
	Use    string   `json:"use,omitempty"`
	KeyOps []string `json:"key_ops,omitempty"`
	Alg    string   `json:"alg,omitempty"`
	KID    string   `json:"kid,omitempty"`
	Crv    string   `json:"crv,omitempty"`
	N      string   `json:"n,omitempty"`
	E      string   `json:"e,omitempty"`
	X      string   `json:"x,omitempty"`
	Y      string   `json:"y,omitempty"`
}

// PublicJWK renders the public half of k as a JWK struct.
func (k SigningKey) PublicJWK() JWK {
	jwk := JWK{}
	if v, ok := k.kid.Get(); ok {
		jwk.KID = v
	}
	if v, ok := k.alg.Get(); ok {
		jwk.Alg = v
	}
	if v, ok := k.use.Get(); ok {
		jwk.Use = v
	}
	if v, ok := k.keyOps.Get(); ok {
		jwk.KeyOps = slices.Clone(v)
	}
	if k.rsa != nil {
		pub := k.rsa.PublicKey
		jwk.Kty = "RSA"
		jwk.N = base64.RawURLEncoding.EncodeToString(pub.N.Bytes())
		jwk.E = base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes())
		return jwk
	}
	if k.ec != nil {
		pub := k.ec.PublicKey
		jwk.Kty = "EC"
		crv, coordLen, err := ecCurveParams(pub.Curve)
		if err != nil {
			panic("jwkstest: " + err.Error())
		}
		raw, err := pub.Bytes()
		if err != nil || len(raw) != 1+2*coordLen || raw[0] != 0x04 {
			panic("jwkstest: invalid EC public key encoding")
		}
		jwk.Crv = crv
		jwk.X = base64.RawURLEncoding.EncodeToString(raw[1 : 1+coordLen])
		jwk.Y = base64.RawURLEncoding.EncodeToString(raw[1+coordLen:])
		return jwk
	}
	panic("jwkstest: zero SigningKey")
}

func ecCurveParams(c elliptic.Curve) (name string, coordLen int, err error) {
	switch c {
	case elliptic.P256():
		return "P-256", 32, nil
	case elliptic.P384():
		return "P-384", 48, nil
	case elliptic.P521():
		return "P-521", 66, nil
	default:
		return "", 0, errors.New("unsupported elliptic curve")
	}
}

// EncodeJWKS encodes keys as a deterministic JWKS JSON document.
func EncodeJWKS(keys ...JWK) ([]byte, error) {
	doc := struct {
		Keys []JWK `json:"keys"`
	}{Keys: keys}
	if doc.Keys == nil {
		doc.Keys = []JWK{}
	}
	return json.Marshal(doc, json.Deterministic(true))
}

// MintRawJWT encodes exact headerJSON, payloadJSON, and sig bytes as an
// unpadded base64url compact three-segment JWS string.
func MintRawJWT(headerJSON, payloadJSON, sig []byte) string {
	return base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON) + "." +
		base64.RawURLEncoding.EncodeToString(sig)
}

// SignJWT signs exact headerJSON and payloadJSON using key and alg (one of the
// nine RS/PS/ES algorithms) and returns the compact JWS string.
func SignJWT(key SigningKey, alg string, headerJSON, payloadJSON []byte) (string, error) {
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON)
	sig, err := signBytes(key, alg, []byte(signingInput))
	if err != nil {
		return "", err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// MintJWT builds a compact JWT header with alg (and optional kid) and a
// deterministic JSON payload from claims, then signs it with key.
func MintJWT(key SigningKey, alg string, kid opt.Val[string], claims map[string]any) (string, error) {
	hdr := map[string]any{"alg": alg}
	if id, ok := kid.Get(); ok {
		hdr["kid"] = id
	}
	hdrJSON, err := json.Marshal(hdr, json.Deterministic(true))
	if err != nil {
		return "", err
	}
	payloadMap := make(map[string]any, len(claims))
	maps.Copy(payloadMap, claims)
	payloadJSON, err := json.Marshal(payloadMap, json.Deterministic(true))
	if err != nil {
		return "", err
	}
	return SignJWT(key, alg, hdrJSON, payloadJSON)
}

// MintHS256JWT signs exact headerJSON and payloadJSON with HMAC-SHA256 for
// negative testing.
func MintHS256JWT(secret, headerJSON, payloadJSON []byte) string {
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// SignDERECDSA signs exact headerJSON and payloadJSON using an ASN.1 DER ECDSA
// signature for negative testing.
func SignDERECDSA(key SigningKey, alg string, headerJSON, payloadJSON []byte) (string, error) {
	if key.ec == nil {
		return "", errors.New("jwkstest: DER ECDSA signing requires an EC key")
	}
	_, coordLen, err := algParams(alg)
	if err != nil || coordLen == 0 {
		return "", errors.New("jwkstest: DER ECDSA signing requires an ES algorithm")
	}
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON)
	digest, err := hashDigest(alg, []byte(signingInput))
	if err != nil {
		return "", err
	}
	//detcheck:allow Go stdlib ECDSA ASN.1 signing requires crypto/rand.Reader for the per-signature nonce
	sig, err := ecdsa.SignASN1(rand.Reader, key.ec, digest)
	if err != nil {
		return "", err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func algParams(alg string) (h crypto.Hash, coordLen int, err error) {
	switch alg {
	case "RS256", "PS256":
		return crypto.SHA256, 0, nil
	case "RS384", "PS384":
		return crypto.SHA384, 0, nil
	case "RS512", "PS512":
		return crypto.SHA512, 0, nil
	case "ES256":
		return crypto.SHA256, 32, nil
	case "ES384":
		return crypto.SHA384, 48, nil
	case "ES512":
		return crypto.SHA512, 66, nil
	default:
		return 0, 0, fmt.Errorf("jwkstest: unsupported signing algorithm %q", alg)
	}
}

func hashDigest(alg string, data []byte) ([]byte, error) {
	switch alg {
	case "RS256", "PS256", "ES256":
		sum := sha256.Sum256(data)
		return sum[:], nil
	case "RS384", "PS384", "ES384":
		sum := sha512.Sum384(data)
		return sum[:], nil
	case "RS512", "PS512", "ES512":
		sum := sha512.Sum512(data)
		return sum[:], nil
	default:
		return nil, fmt.Errorf("jwkstest: unsupported signing algorithm %q", alg)
	}
}

func signBytes(key SigningKey, alg string, data []byte) ([]byte, error) {
	h, coordLen, err := algParams(alg)
	if err != nil {
		return nil, err
	}
	digest, err := hashDigest(alg, data)
	if err != nil {
		return nil, err
	}
	switch alg {
	case "RS256", "RS384", "RS512":
		if key.rsa == nil {
			return nil, errors.New("jwkstest: algorithm requires an RSA key")
		}
		return rsa.SignPKCS1v15(nil, key.rsa, h, digest)
	case "PS256", "PS384", "PS512":
		if key.rsa == nil {
			return nil, errors.New("jwkstest: algorithm requires an RSA key")
		}
		//detcheck:allow Go stdlib RSA-PSS signing requires crypto/rand.Reader for the salt
		return rsa.SignPSS(rand.Reader, key.rsa, h, digest, &rsa.PSSOptions{
			SaltLength: rsa.PSSSaltLengthEqualsHash,
		})
	case "ES256", "ES384", "ES512":
		if key.ec == nil {
			return nil, errors.New("jwkstest: algorithm requires an EC key")
		}
		_, wantLen, err := ecCurveParams(key.ec.Curve)
		if err != nil || wantLen != coordLen {
			return nil, errors.New("jwkstest: EC key curve does not match algorithm")
		}
		//detcheck:allow Go stdlib ECDSA signing requires crypto/rand.Reader for the per-signature nonce
		r, s, err := ecdsa.Sign(rand.Reader, key.ec, digest)
		if err != nil {
			return nil, err
		}
		sig := make([]byte, 2*coordLen)
		r.FillBytes(sig[:coordLen])
		s.FillBytes(sig[coordLen:])
		return sig, nil
	default:
		return nil, fmt.Errorf("jwkstest: unsupported signing algorithm %q", alg)
	}
}
