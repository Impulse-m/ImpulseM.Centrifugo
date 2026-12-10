package jwks

import (
	"crypto/mldsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/rakutentech/jwk-go/jwk"
	"github.com/rs/zerolog/log"
)

// ktyAKP is the key type of ML-DSA keys (RFC 9964 section 3). The jwk library does not know it.
const ktyAKP = "AKP"

// errInvalidAKPKey is returned for an AKP key which can't be used: no known alg, a pub which is not the
// canonical base64url of a public key of that alg, or a priv, which a public key must not carry.
var errInvalidAKPKey = errors.New("jwks: invalid AKP key")

// JWK is a key of a JWKS endpoint, parsed for verification. Kid, Kty, Alg, Use and ParseKeySpec come from
// the embedded key. MLDSAPublicKey is set for keys of type AKP, which the embedded key can't hold.
type JWK struct {
	*jwk.JWK

	MLDSAPublicKey *mldsa.PublicKey
}

// akpKey is the wire form of an AKP key. Only the members a public key uses are read.
type akpKey struct {
	Kid  string          `json:"kid"`
	Alg  string          `json:"alg"`
	Use  string          `json:"use"`
	Pub  string          `json:"pub"`
	Priv json.RawMessage `json:"priv"`
}

// parseKeySet decodes the key set of a JWKS document into the signing keys it has, keyed by kid. A key which
// can't be parsed is skipped, as RFC 7517 section 5 allows, and its kid is absent from the set. A set which has
// keys, and none of them can be parsed, is an error.
func parseKeySet(data []byte) (map[string]*JWK, error) {
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(data, &set); err != nil {
		// The parser error is left out: it can repeat a part of the document.
		return nil, errUnmarshal
	}

	keys := make(map[string]*JWK, len(set.Keys))
	skipped := 0
	for i, raw := range set.Keys {
		key, err := parseKey(raw)
		if err != nil {
			skipped++
			kid, kty := keyIdentity(raw)
			log.Warn().Int("index", i).Str("kid", kid).Str("kty", kty).Msg("skipping JWKS key which can't be used")
			continue
		}
		if key.Use != "sig" {
			// Not interested in other types of Use in Centrifugo.
			continue
		}
		if _, dup := keys[key.Kid]; dup {
			log.Warn().Str("kid", key.Kid).Msg("duplicate kid in JWKS, the last key is used")
		}
		keys[key.Kid] = key
	}

	if len(set.Keys) > 0 && skipped == len(set.Keys) {
		return nil, fmt.Errorf("%w: no key of the set can be used", errConvert)
	}
	return keys, nil
}

// parseKey parses one key of a JWKS document. AKP keys are parsed here, the other key types by the jwk library.
func parseKey(raw json.RawMessage) (*JWK, error) {
	var head struct {
		Kty string `json:"kty"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, err
	}
	if head.Kty == ktyAKP {
		return parseAKPKey(raw)
	}

	var spec jwk.KeySpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return nil, err
	}
	wire, err := spec.ToJWK()
	if err != nil {
		return nil, err
	}
	return &JWK{JWK: wire}, nil
}

// parseAKPKey parses an ML-DSA key of type AKP. The alg is required and selects the parameter set; the pub
// must be the unpadded base64url encoding of the public key. A key with priv is refused, and priv is not read.
func parseAKPKey(raw json.RawMessage) (*JWK, error) {
	var akp akpKey
	if err := json.Unmarshal(raw, &akp); err != nil {
		return nil, err
	}
	if akp.Priv != nil {
		return nil, errInvalidAKPKey
	}

	params, ok := akpParameters(akp.Alg)
	if !ok {
		return nil, errInvalidAKPKey
	}
	pub, err := base64.RawURLEncoding.DecodeString(akp.Pub)
	if err != nil || base64.RawURLEncoding.EncodeToString(pub) != akp.Pub {
		return nil, errInvalidAKPKey
	}
	pubKey, err := mldsa.NewPublicKey(params, pub)
	if err != nil {
		return nil, err
	}

	wire := &jwk.JWK{
		Kid: akp.Kid,
		Kty: ktyAKP,
		Alg: akp.Alg,
		Use: akp.Use,
	}
	return &JWK{JWK: wire, MLDSAPublicKey: pubKey}, nil
}

// akpParameters returns the ML-DSA parameter set named by the alg of an AKP key. The name is matched exactly.
func akpParameters(alg string) (mldsa.Parameters, bool) {
	switch alg {
	case "ML-DSA-44":
		return mldsa.MLDSA44(), true
	case "ML-DSA-65":
		return mldsa.MLDSA65(), true
	case "ML-DSA-87":
		return mldsa.MLDSA87(), true
	default:
		return mldsa.Parameters{}, false
	}
}

// keyIdentity returns the kid and kty of a key for the logs. A member which the key does not have is empty.
func keyIdentity(raw json.RawMessage) (string, string) {
	var identity struct {
		Kid string `json:"kid"`
		Kty string `json:"kty"`
	}
	_ = json.Unmarshal(raw, &identity)
	return identity.Kid, identity.Kty
}
