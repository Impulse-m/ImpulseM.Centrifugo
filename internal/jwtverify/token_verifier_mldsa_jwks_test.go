package jwtverify

import (
	"crypto/mldsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/jwks"

	"github.com/cristalhq/jwt/v5"
	"github.com/stretchr/testify/require"
)

// akpKeyFields is an ML-DSA key of type AKP, as a JWKS endpoint serves it (RFC 9964 section 3).
func akpKeyFields(kid, alg string, pub []byte) map[string]any {
	return map[string]any{
		"kty": "AKP",
		"kid": kid,
		"alg": alg,
		"use": "sig",
		"pub": base64.RawURLEncoding.EncodeToString(pub),
	}
}

// jwksServerWithKeys serves a JWKS document with keys.
func jwksServerWithKeys(t *testing.T, keys ...any) *httptest.Server {
	body, err := json.Marshal(map[string]any{"keys": keys})
	require.NoError(t, err)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(ts.Close)
	return ts
}

func Test_tokenVerifierJWT_MLDSAJWKS(t *testing.T) {
	cfg := config.DefaultConfig()
	cfgContainer, err := config.NewContainer(cfg)
	require.NoError(t, err)
	exp := time.Now().Add(time.Hour).Unix()

	priv65, pub65 := generateTestMLDSAKey(t, mldsa.MLDSA65())
	rsaPrivKey, rsaPubKey := testRSAKey(t, 0)

	t.Run("AKP key verifies", func(t *testing.T) {
		ts := jwksServerWithKeys(t, akpKeyFields("m65", "ML-DSA-65", pub65.Bytes()))
		verifier, err := NewTokenVerifierJWT(VerifierConfig{JWKSPublicEndpoint: ts.URL}, cfgContainer)
		require.NoError(t, err)

		ct, err := verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("m65")), false)
		require.NoError(t, err)
		require.Equal(t, "user1", ct.UserID)
	})

	t.Run("AKP key with another alg than the token rejected", func(t *testing.T) {
		ts := jwksServerWithKeys(t, akpKeyFields("m65", "ML-DSA-65", pub65.Bytes()))
		verifier, err := NewTokenVerifierJWT(VerifierConfig{JWKSPublicEndpoint: ts.URL}, cfgContainer)
		require.NoError(t, err)

		claims := &ConnectTokenClaims{
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "user1",
				ExpiresAt: jwt.NewNumericDate(time.Unix(exp, 0)),
			},
		}
		token := getMLDSAToken(t, algMLDSA44, mldsa.MLDSA65(), priv65, claims, jwt.WithKeyID("m65"))
		_, err = verifier.VerifyConnectToken(token, false)
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("AKP keys which can't be used are skipped", func(t *testing.T) {
		noAlg := akpKeyFields("bad", "ML-DSA-65", pub65.Bytes())
		delete(noAlg, "alg")
		padded := akpKeyFields("bad", "ML-DSA-65", pub65.Bytes())
		padded["pub"] = base64.URLEncoding.EncodeToString(pub65.Bytes())
		withPriv := akpKeyFields("bad", "ML-DSA-65", pub65.Bytes())
		withPriv["priv"] = base64.RawURLEncoding.EncodeToString(make([]byte, mldsa.PrivateKeySize))
		unusable := map[string]map[string]any{
			"without alg": noAlg,
			"padded pub":  padded,
			"short pub":   akpKeyFields("bad", "ML-DSA-65", pub65.Bytes()[:100]),
			"with priv":   withPriv,
		}
		for name, key := range unusable {
			t.Run(name, func(t *testing.T) {
				// The RSA key keeps the set usable, so the kid of the skipped key is simply not there.
				ts := jwksServerWithKeys(t, json.RawMessage(rsaJWK("rsa", rsaPubKey)), key)
				verifier, err := NewTokenVerifierJWT(VerifierConfig{JWKSPublicEndpoint: ts.URL}, cfgContainer)
				require.NoError(t, err)

				_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("bad")), false)
				require.ErrorIs(t, err, ErrTokenExpired)
			})
		}
	})

	t.Run("set with an unknown kty key still verifies RSA tokens", func(t *testing.T) {
		ts := jwksServerWithKeys(t,
			map[string]any{"kty": "XYZ", "kid": "future", "use": "sig"},
			json.RawMessage(rsaJWK("rsa", rsaPubKey)),
		)
		verifier, err := NewTokenVerifierJWT(VerifierConfig{JWKSPublicEndpoint: ts.URL}, cfgContainer)
		require.NoError(t, err)

		ct, err := verifier.VerifyConnectToken(getRSAConnToken("user1", exp, rsaPrivKey, jwt.WithKeyID("rsa")), false)
		require.NoError(t, err)
		require.Equal(t, "user1", ct.UserID)
	})

	t.Run("AKP key does not verify an EdDSA token", func(t *testing.T) {
		ts := jwksServerWithKeys(t, akpKeyFields("m65", "ML-DSA-65", pub65.Bytes()))
		verifier, err := NewTokenVerifierJWT(VerifierConfig{JWKSPublicEndpoint: ts.URL}, cfgContainer)
		require.NoError(t, err)

		edPriv, _ := generateTestEd25519Keys(t)
		_, err = verifier.VerifyConnectToken(getEd25519ConnToken(t, "user1", exp, edPriv, jwt.WithKeyID("m65")), false)
		require.Error(t, err)
		require.NotErrorIs(t, err, jwks.ErrUnavailable)
	})
}
