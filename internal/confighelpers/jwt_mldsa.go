package confighelpers

import (
	"crypto/mldsa"
	"fmt"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
	"github.com/centrifugal/centrifugo/v6/internal/jwtutils"
)

// parseMLDSAPublicKeys parses the static ML-DSA keys of a token config, keyed by kid. The keys are nil when none
// is configured.
func parseMLDSAPublicKeys(keys configtypes.MLDSAPublicKeys) (map[string]*mldsa.PublicKey, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	parsed := make(map[string]*mldsa.PublicKey, len(keys))
	for i, key := range keys {
		if _, ok := parsed[key.KID]; ok {
			return nil, fmt.Errorf("duplicate ML-DSA public key kid %q at index %d", key.KID, i)
		}
		// The parser error is left out: it can repeat the key.
		pubKey, err := jwtutils.ParseMLDSAPublicKeyFromPEM([]byte(key.PublicKey))
		if err != nil {
			return nil, fmt.Errorf("error parsing ML-DSA public key at index %d (kid %q)", i, key.KID)
		}
		parsed[key.KID] = pubKey
	}
	return parsed, nil
}
