package config

import (
	"fmt"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
)

// validateJWKSStaleMaxAge checks jwks_stale_max_age of a token config. A negative limit has no meaning: zero
// turns the limit off.
func validateJWKSStaleMaxAge(name string, token configtypes.Token) error {
	if token.JWKSStaleMaxAge.ToDuration() < 0 {
		return fmt.Errorf("in %s: jwks_stale_max_age must not be negative, use 0 to turn the limit off", name)
	}
	return nil
}
