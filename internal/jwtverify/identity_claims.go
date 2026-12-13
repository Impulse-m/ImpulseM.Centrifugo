package jwtverify

import (
	"fmt"
	"slices"

	"github.com/tidwall/gjson"
)

// identityClaimsFromClaims returns the JSON fragment of the claims listed in IdentityClaims, as `"name":value` pairs
// joined by commas, in the configured order. A listed claim is matched against the top-level keys exactly, with no
// path syntax. Its value is copied as the raw JSON bytes of the token, so its type and its text stay as issued. A
// listed claim which is absent is left out. A listed claim which occurs more than once makes the token invalid,
// because parsers disagree on which duplicate wins. An unlisted duplicate is ignored. Without a list nothing is parsed
// and the result is nil. The names are validated by the config to ^[A-Za-z0-9_.:/-]{1,128}$, so they are written
// between quotes without escaping. The error names the claim, never its value.
func (verifier *VerifierJWT) identityClaimsFromClaims(claims []byte) ([]byte, error) {
	if len(verifier.identityClaims) == 0 {
		return nil, nil
	}
	seen := make([]bool, len(verifier.identityClaims))
	raws := make([]string, len(verifier.identityClaims))
	var duplicate string
	var duplicated bool
	gjson.ParseBytes(claims).ForEach(func(key gjson.Result, value gjson.Result) bool {
		index := slices.Index(verifier.identityClaims, key.String())
		if index < 0 {
			return true
		}
		if seen[index] {
			duplicate = verifier.identityClaims[index]
			duplicated = true
			return false
		}
		seen[index] = true
		raws[index] = value.Raw
		return true
	})
	if duplicated {
		return nil, fmt.Errorf("%w: identity claim %q is given more than once", ErrInvalidToken, duplicate)
	}
	size := 0
	for i, found := range seen {
		if found {
			size += len(verifier.identityClaims[i]) + len(raws[i]) + 4
		}
	}
	if size == 0 {
		return nil, nil
	}
	fragment := make([]byte, 0, size)
	for i, found := range seen {
		if !found {
			continue
		}
		if len(fragment) > 0 {
			fragment = append(fragment, ',')
		}
		fragment = append(fragment, '"')
		fragment = append(fragment, verifier.identityClaims[i]...)
		fragment = append(fragment, '"', ':')
		fragment = append(fragment, raws[i]...)
	}
	return fragment, nil
}
