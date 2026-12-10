package config

import (
	"fmt"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
)

// validateMLDSAPublicKeys checks the static ML-DSA keys of a token config. A kid of an Ed25519 key can not be
// reused: the two kinds of keys are selected by the same kid header.
func validateMLDSAPublicKeys(name string, token configtypes.Token) error {
	if len(token.MLDSAPublicKeys) == 0 {
		return nil
	}
	if token.JWKSPublicEndpoint != "" {
		return fmt.Errorf("in %s: mldsa_public_keys can not be used together with jwks_public_endpoint", name)
	}
	ed25519KIDs := make(map[string]struct{}, len(token.Ed25519PublicKeys))
	for _, key := range token.Ed25519PublicKeys {
		if key.KID != "" {
			ed25519KIDs[key.KID] = struct{}{}
		}
	}
	seenKIDs := make(map[string]struct{}, len(token.MLDSAPublicKeys))
	for i, key := range token.MLDSAPublicKeys {
		if key.PublicKey == "" {
			return fmt.Errorf("in %s: mldsa_public_keys[%d]: public_key is required", name, i)
		}
		if key.KID == "" && len(token.MLDSAPublicKeys) > 1 {
			return fmt.Errorf("in %s: mldsa_public_keys[%d]: kid is required when more than one key is configured", name, i)
		}
		if _, ok := seenKIDs[key.KID]; ok {
			return fmt.Errorf("in %s: mldsa_public_keys[%d]: duplicate kid \"%s\"", name, i, key.KID)
		}
		if _, ok := ed25519KIDs[key.KID]; ok {
			return fmt.Errorf("in %s: mldsa_public_keys[%d]: kid \"%s\" is already used by ed25519_public_keys", name, i, key.KID)
		}
		seenKIDs[key.KID] = struct{}{}
	}
	return nil
}
