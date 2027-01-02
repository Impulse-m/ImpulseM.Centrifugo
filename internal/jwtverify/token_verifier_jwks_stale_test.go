package jwtverify

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// staleMaxAgeOf returns the stale max age of the JWKS manager of the verifier. The manager keeps it in an
// unexported field, so it is read by reflection: the jwks package tests what the manager does with it.
func staleMaxAgeOf(verifier *VerifierJWT) time.Duration {
	return time.Duration(reflect.ValueOf(verifier.jwksManager.Manager).Elem().FieldByName("staleMaxAge").Int())
}

func TestVerifierJWKSStaleMaxAgePassedToManager(t *testing.T) {
	const endpoint = "https://example.com/.well-known/jwks.json"
	verifier, err := NewTokenVerifierJWT(VerifierConfig{JWKSPublicEndpoint: endpoint, JWKSStaleMaxAge: time.Hour}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = verifier.Close() })
	require.Equal(t, time.Hour, staleMaxAgeOf(verifier))

	require.NoError(t, verifier.Reload(VerifierConfig{JWKSPublicEndpoint: endpoint, JWKSStaleMaxAge: 10 * time.Minute}))
	require.Equal(t, 10*time.Minute, staleMaxAgeOf(verifier))
}
