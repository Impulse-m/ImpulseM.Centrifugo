package jwtverify

import (
	"fmt"

	"github.com/cristalhq/jwt/v5"
)

// selectVerifierByKID selects a verifier of one key family by the kid header of a token. A token without kid
// selects the verifier only when exactly one key of the family is configured. A key configured without kid is
// not bound to a kid, so any kid selects it when it is the only key. family names the keys in the errors.
func selectVerifierByKID(verifiers map[string]jwt.Verifier, kid string, errUnknown error, family string) (jwt.Verifier, error) {
	if kid == "" {
		if len(verifiers) != 1 {
			return nil, fmt.Errorf("%w: token without kid and %d %s keys configured", errUnknown, len(verifiers), family)
		}
		var only jwt.Verifier
		for _, verifier := range verifiers {
			only = verifier
		}
		return only, nil
	}
	if verifier := verifiers[kid]; verifier != nil {
		return verifier, nil
	}
	unkeyed, ok := verifiers[""]
	if !ok || len(verifiers) != 1 {
		return nil, fmt.Errorf("%w: %q", errUnknown, kid)
	}
	return unkeyed, nil
}
