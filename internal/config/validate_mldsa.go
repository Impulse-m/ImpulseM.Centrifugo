package config

import (
	"fmt"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
)

// validateMLDSAPublicKeys checks the static ML-DSA keys of a token config. A kid of an Ed25519 key can not be
// reused: the two kinds of keys are selected by the same kid header.
func validateMLDSAPublicKeys(name string, token configtypes.Token) error {
	if err := validatePublicKeyList(name, "mldsa_public_keys", token.JWKSPublicEndpoint, mldsaPublicKeyEntries(token.MLDSAPublicKeys)); err != nil {
		return err
	}
	ed25519KIDs := make(map[string]struct{}, len(token.Ed25519PublicKeys))
	for _, key := range token.Ed25519PublicKeys {
		if key.KID != "" {
			ed25519KIDs[key.KID] = struct{}{}
		}
	}
	for i, key := range token.MLDSAPublicKeys {
		if _, ok := ed25519KIDs[key.KID]; ok {
			return fmt.Errorf("in %s: mldsa_public_keys[%d]: kid \"%s\" is already used by ed25519_public_keys", name, i, key.KID)
		}
	}
	return nil
}

func mldsaPublicKeyEntries(keys configtypes.MLDSAPublicKeys) []publicKeyEntry {
	entries := make([]publicKeyEntry, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, publicKeyEntry{kid: key.KID, publicKey: key.PublicKey})
	}
	return entries
}
