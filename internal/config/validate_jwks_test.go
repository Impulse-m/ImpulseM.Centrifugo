package config

import (
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

func TestValidateTokensJWKSStaleMaxAgeNegative(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Client.Token.JWKSStaleMaxAge = configtypes.Duration(-time.Second)
	require.EqualError(t, validateTokens(cfg),
		"in client.token: jwks_stale_max_age must not be negative, use 0 to turn the limit off")

	cfg = DefaultConfig()
	cfg.Client.SubscriptionToken.JWKSStaleMaxAge = configtypes.Duration(-time.Second)
	require.EqualError(t, validateTokens(cfg),
		"in client.subscription_token: jwks_stale_max_age must not be negative, use 0 to turn the limit off")
}

func TestValidateTokensJWKSStaleMaxAgeZeroAndPositive(t *testing.T) {
	for _, d := range []time.Duration{0, time.Minute, time.Hour} {
		cfg := DefaultConfig()
		cfg.Client.Token.JWKSStaleMaxAge = configtypes.Duration(d)
		cfg.Client.SubscriptionToken.JWKSStaleMaxAge = configtypes.Duration(d)
		require.NoError(t, validateTokens(cfg), d.String())
	}
}

func TestJWKSStaleMaxAgeLoadedFromFile(t *testing.T) {
	conf, meta := loadSubscriptionTokenConfig(t, `{
		"client": {
			"token": {"jwks_stale_max_age": "1h"},
			"subscription_token": {"enabled": true, "jwks_stale_max_age": "30m"}
		}
	}`)
	require.Empty(t, meta.UnknownKeys)
	require.Equal(t, configtypes.Duration(time.Hour), conf.Client.Token.JWKSStaleMaxAge)
	require.Equal(t, configtypes.Duration(30*time.Minute), conf.Client.SubscriptionToken.JWKSStaleMaxAge)
}

func TestJWKSStaleMaxAgeLoadedFromEnv(t *testing.T) {
	t.Setenv("CENTRIFUGO_CLIENT_TOKEN_JWKS_STALE_MAX_AGE", "1h")
	t.Setenv("CENTRIFUGO_CLIENT_SUBSCRIPTION_TOKEN_JWKS_STALE_MAX_AGE", "30m")
	conf, meta := loadSubscriptionTokenConfig(t, `{}`)
	require.Empty(t, meta.UnknownKeys)
	require.Empty(t, meta.UnknownEnvs)
	require.Equal(t, configtypes.Duration(time.Hour), conf.Client.Token.JWKSStaleMaxAge)
	require.Equal(t, configtypes.Duration(30*time.Minute), conf.Client.SubscriptionToken.JWKSStaleMaxAge)
}

func TestJWKSStaleMaxAgeDefaultIsZero(t *testing.T) {
	conf, meta := loadSubscriptionTokenConfig(t, `{}`)
	require.Empty(t, meta.UnknownKeys)
	require.Empty(t, meta.UnknownEnvs)
	require.Zero(t, conf.Client.Token.JWKSStaleMaxAge)
	require.Zero(t, conf.Client.SubscriptionToken.JWKSStaleMaxAge)
}
