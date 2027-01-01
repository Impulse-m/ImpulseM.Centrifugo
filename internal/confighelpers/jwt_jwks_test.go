package confighelpers

import (
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

func TestMakeVerifierConfigJWKSStaleMaxAge(t *testing.T) {
	cfg, err := MakeVerifierConfig(configtypes.Token{
		JWKSPublicEndpoint: "https://example.com/jwks",
		JWKSStaleMaxAge:    configtypes.Duration(time.Hour),
	})
	require.NoError(t, err)
	require.Equal(t, time.Hour, cfg.JWKSStaleMaxAge)
}

func TestMakeVerifierConfigJWKSStaleMaxAgeZero(t *testing.T) {
	cfg, err := MakeVerifierConfig(configtypes.Token{JWKSPublicEndpoint: "https://example.com/jwks"})
	require.NoError(t, err)
	require.Zero(t, cfg.JWKSStaleMaxAge)
}
