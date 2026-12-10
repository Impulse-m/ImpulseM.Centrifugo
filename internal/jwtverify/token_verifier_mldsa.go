package jwtverify

import (
	"crypto/mldsa"
	"errors"
	"fmt"

	"github.com/centrifugal/centrifugo/v6/internal/jwks"

	"github.com/cristalhq/jwt/v5"
	"github.com/rs/zerolog/log"
)

// Algorithm names of ML-DSA JWS signatures (RFC 9964).
const (
	algMLDSA44 jwt.Algorithm = "ML-DSA-44"
	algMLDSA65 jwt.Algorithm = "ML-DSA-65"
	algMLDSA87 jwt.Algorithm = "ML-DSA-87"
)

// errUnknownMLDSAKeyID is returned when an ML-DSA token selects a key which is not configured.
var errUnknownMLDSAKeyID = errors.New("unknown ML-DSA key ID")

// mldsaVerifier verifies ML-DSA signed tokens with one public key. It implements jwt.Verifier.
type mldsaVerifier struct {
	params    mldsa.Parameters
	publicKey *mldsa.PublicKey
}

func (v *mldsaVerifier) Algorithm() jwt.Algorithm {
	return jwt.Algorithm(v.params.String())
}

// Verify checks the alg header against the parameter set of the key, the signature length, and then the
// signature over the JWS signing input, with the empty context string RFC 9964 requires.
func (v *mldsaVerifier) Verify(token *jwt.Token) error {
	switch {
	case token == nil:
		return jwt.ErrUninitializedToken
	case token.Header().Algorithm != v.Algorithm():
		return jwt.ErrAlgorithmMismatch
	case len(token.Signature()) != v.params.SignatureSize():
		return jwt.ErrInvalidSignature
	case mldsa.Verify(v.publicKey, token.PayloadPart(), token.Signature(), nil) != nil:
		return jwt.ErrInvalidSignature
	default:
		return nil
	}
}

// setMLDSAKeys creates ML-DSA verifiers for the given keys, keyed by kid. Without keys the verifiers are left
// as they are.
func (s *algorithms) setMLDSAKeys(mldsaPubKeys map[string]*mldsa.PublicKey) error {
	if len(mldsaPubKeys) == 0 {
		return nil
	}
	verifiers := make(map[string]jwt.Verifier, len(mldsaPubKeys))
	for kid, pubKey := range mldsaPubKeys {
		if pubKey == nil {
			return fmt.Errorf("%w: ML-DSA key with kid %q", errPublicKeyInvalid, kid)
		}
		verifiers[kid] = &mldsaVerifier{params: pubKey.Parameters(), publicKey: pubKey}
	}
	s.MLDSA = verifiers
	log.Info().Int("keys", len(mldsaPubKeys)).Msg("enabled ML-DSA verifiers")
	return nil
}

// verifyMLDSA selects an ML-DSA key by token kid header and verifies the token with it. A token without kid is
// verified only when exactly one ML-DSA key is configured.
func (s *algorithms) verifyMLDSA(token *jwt.Token) error {
	if len(s.MLDSA) == 0 {
		return fmt.Errorf("%w: %s", errDisabledAlgorithm, string(token.Header().Algorithm))
	}
	var verifier jwt.Verifier
	kid := token.Header().KeyID
	if kid == "" {
		if len(s.MLDSA) != 1 {
			return fmt.Errorf("%w: token without kid and %d ML-DSA keys configured", errUnknownMLDSAKeyID, len(s.MLDSA))
		}
		for _, v := range s.MLDSA {
			verifier = v
		}
	} else {
		verifier = s.MLDSA[kid]
		if verifier == nil {
			// A single key configured without kid is not bound to a kid, any kid selects it.
			unkeyed, ok := s.MLDSA[""]
			if !ok || len(s.MLDSA) != 1 {
				return fmt.Errorf("%w: %q", errUnknownMLDSAKeyID, kid)
			}
			verifier = unkeyed
		}
	}
	return verifier.Verify(token)
}

// verifyMLDSAKey verifies an ML-DSA token with an AKP key of a JWKS endpoint. The alg of the token must be the
// alg of the key.
func verifyMLDSAKey(token *jwt.Token, key *jwks.JWK) error {
	if key.MLDSAPublicKey == nil {
		return errPublicKeyInvalid
	}
	if key.Alg != string(token.Header().Algorithm) {
		return jwt.ErrAlgorithmMismatch
	}
	verifier := &mldsaVerifier{params: key.MLDSAPublicKey.Parameters(), publicKey: key.MLDSAPublicKey}
	return verifier.Verify(token)
}
