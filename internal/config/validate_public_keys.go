package config

import (
	"fmt"
)

// publicKeyEntry is a static public key of a token config, of any key family.
type publicKeyEntry struct {
	kid       string
	publicKey string
}

// validatePublicKeyList checks a list of static public keys of a token config: the key is set, the kid is set
// when there is more than one key, the kids are unique, and the list is not used with a JWKS endpoint. field is
// the config name of the list.
func validatePublicKeyList(name, field, jwksEndpoint string, keys []publicKeyEntry) error {
	if len(keys) == 0 {
		return nil
	}
	if jwksEndpoint != "" {
		return fmt.Errorf("in %s: %s can not be used together with jwks_public_endpoint", name, field)
	}
	seenKIDs := make(map[string]struct{}, len(keys))
	for i, key := range keys {
		if key.publicKey == "" {
			return fmt.Errorf("in %s: %s[%d]: public_key is required", name, field, i)
		}
		if key.kid == "" && len(keys) > 1 {
			return fmt.Errorf("in %s: %s[%d]: kid is required when more than one key is configured", name, field, i)
		}
		if _, ok := seenKIDs[key.kid]; ok {
			return fmt.Errorf("in %s: %s[%d]: duplicate kid \"%s\"", name, field, i, key.kid)
		}
		seenKIDs[key.kid] = struct{}{}
	}
	return nil
}
