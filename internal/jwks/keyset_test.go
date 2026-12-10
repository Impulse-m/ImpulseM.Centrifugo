package jwks

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rakutentech/jwk-go/jwk"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

// captureLogs sends the global logger to a buffer for the rest of the test.
func captureLogs(t *testing.T) *bytes.Buffer {
	buf := &bytes.Buffer{}
	original := log.Logger
	log.Logger = zerolog.New(buf)
	t.Cleanup(func() { log.Logger = original })
	return buf
}

// rsaKeyRaw is the JWK of an RSA public key, as a JWKS endpoint serves it.
func rsaKeyRaw(t *testing.T, kid string, pub *rsa.PublicKey) json.RawMessage {
	spec := jwk.NewSpecWithID(kid, pub)
	spec.Use = "sig"
	data, err := json.Marshal(spec)
	require.NoError(t, err)
	return data
}

// keySetBody is a JWKS document with the given keys.
func keySetBody(t *testing.T, keys ...any) []byte {
	data, err := json.Marshal(map[string]any{"keys": keys})
	require.NoError(t, err)
	return data
}

// akpFields is an ML-DSA key of type AKP, as RFC 9964 defines it.
func akpFields(kid, alg, pub string) map[string]any {
	return map[string]any{
		"kty": "AKP",
		"kid": kid,
		"alg": alg,
		"use": "sig",
		"pub": pub,
	}
}

// rawJWKSHandler serves body as the JWKS document, as is.
func rawJWKSHandler(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}
}

// An AKP key which can be used is parsed, with its public key.
func TestParseKeySetAKP(t *testing.T) {
	priv, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	pub := base64.RawURLEncoding.EncodeToString(priv.PublicKey().Bytes())

	keys, err := parseKeySet(keySetBody(t, akpFields("good", "ML-DSA-65", pub)))
	require.NoError(t, err)
	require.Len(t, keys, 1)
	key := keys["good"]
	require.NotNil(t, key)
	require.Equal(t, "AKP", key.Kty)
	require.Equal(t, "ML-DSA-65", key.Alg)
	require.True(t, key.MLDSAPublicKey.Equal(priv.PublicKey()))
}

// A key which can't be used is skipped, and the rest of the set is kept.
func TestParseKeySetSkipsUnusableKeys(t *testing.T) {
	priv, err := mldsa.GenerateKey(mldsa.MLDSA44())
	require.NoError(t, err)
	pub := base64.RawURLEncoding.EncodeToString(priv.PublicKey().Bytes())
	_, rsaPub, err := randomKeys(0)
	require.NoError(t, err)
	rsaKey := rsaKeyRaw(t, "rsa", rsaPub)

	noAlg := akpFields("bad", "ML-DSA-44", pub)
	delete(noAlg, "alg")
	withPriv := akpFields("bad", "ML-DSA-44", pub)
	withPriv["priv"] = base64.RawURLEncoding.EncodeToString(make([]byte, mldsa.PrivateKeySize))
	forEncryption := akpFields("bad", "ML-DSA-44", pub)
	forEncryption["use"] = "enc"

	cases := []struct {
		name string
		key  map[string]any
	}{
		{
			name: "unknown kty",
			key:  map[string]any{"kty": "XYZ", "kid": "bad", "use": "sig"},
		},
		{
			name: "AKP without alg",
			key:  noAlg,
		},
		{
			name: "AKP with unknown alg",
			key:  akpFields("bad", "ML-DSA-99", pub),
		},
		{
			name: "AKP with alg in other case",
			key:  akpFields("bad", "ml-dsa-44", pub),
		},
		{
			name: "AKP with padded pub",
			key:  akpFields("bad", "ML-DSA-44", base64.URLEncoding.EncodeToString(priv.PublicKey().Bytes())),
		},
		{
			name: "AKP with invalid pub",
			key:  akpFields("bad", "ML-DSA-44", base64.RawURLEncoding.EncodeToString(priv.PublicKey().Bytes()[:100])),
		},
		{
			name: "AKP with priv",
			key:  withPriv,
		},
		{
			name: "AKP for encryption is not a signing key",
			key:  forEncryption,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			keys, err := parseKeySet(keySetBody(t, rsaKey, tc.key))
			require.NoError(t, err)
			require.Len(t, keys, 1)
			require.Contains(t, keys, "rsa")
			require.NotContains(t, keys, "bad")
		})
	}
}

// A set in which no key can be used is an error, as before; an empty set is not.
func TestParseKeySetAllKeysSkipped(t *testing.T) {
	_, err := parseKeySet([]byte(`{"keys":[{"kty":"XYZ","kid":"a"},{"kty":"AKP","kid":"b"}]}`))
	require.ErrorIs(t, err, errConvert)

	for _, body := range []string{`{}`, `{"keys": null}`, `{"keys": []}`} {
		keys, err := parseKeySet([]byte(body))
		require.NoError(t, err, body)
		require.Empty(t, keys, body)
	}

	_, err = parseKeySet([]byte(`...`))
	require.ErrorIs(t, err, errUnmarshal)
	_, err = parseKeySet([]byte(`[]`))
	require.ErrorIs(t, err, errUnmarshal)
}

// A duplicate kid keeps the last key, and is logged with the kid.
func TestParseKeySetDuplicateKid(t *testing.T) {
	buf := captureLogs(t)
	_, pub1, err := randomKeys(0)
	require.NoError(t, err)
	_, pub2, err := randomKeys(1)
	require.NoError(t, err)

	keys, err := parseKeySet(keySetBody(t, rsaKeyRaw(t, "dup", pub1), rsaKeyRaw(t, "dup", pub2)))
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.Equal(t, pub2.N, parseRSA(t, keys["dup"]).N)
	require.Contains(t, buf.String(), "duplicate kid")
	require.Contains(t, buf.String(), `"kid":"dup"`)
}

// A skipped key is logged with its index, kid and kty only.
func TestParseKeySetSkipLogsIdentityOnly(t *testing.T) {
	buf := captureLogs(t)
	keys, err := parseKeySet([]byte(`{"keys":[{"kty":"XYZ","kid":"odd","d":"secret-material","use":"sig"},{"kty":"RSA","kid":"broken","n":"!!"}]}`))
	require.ErrorIs(t, err, errConvert)
	require.Nil(t, keys)
	require.Contains(t, buf.String(), `"kty":"XYZ"`)
	require.Contains(t, buf.String(), `"kid":"odd"`)
	require.NotContains(t, buf.String(), "secret-material")
}

// A manager whose endpoint serves only keys which can't be used keeps serving the keys it had.
func TestManagerFetchKey_AllKeysSkippedUsesStaleKeys(t *testing.T) {
	const ttl = 100 * time.Millisecond
	_, pubKey, err := randomKeys(0)
	require.NoError(t, err)

	ts := newRotatingJWKSServer(t, testKey{"kid", pubKey})
	manager := newRotationTestManager(t, ts.URL, ttl)
	manager.staleRetryInterval = time.Minute
	ctx := context.Background()

	_, err = manager.FetchKey(ctx, "kid", nil)
	require.NoError(t, err)

	ts.handler.Store(rawJWKSHandler(`{"keys":[{"kty":"XYZ","kid":"kid","use":"sig"}]}`))
	require.Eventually(t, func() bool {
		_, err := manager.cache.Get(cacheKey(ts.URL, "kid"))
		return errors.Is(err, ErrCacheNotFound)
	}, 10*ttl, ttl/20)
	key, err := manager.FetchKey(ctx, "kid", nil)
	require.NoError(t, err)
	require.Equal(t, pubKey.N, parseRSA(t, key).N)
}

// Without keys in the cache, a set in which no key can be used is unavailable, not a missing key.
func TestManagerFetchKey_AllKeysSkippedUnavailable(t *testing.T) {
	ts := httptest.NewServer(rawJWKSHandler(`{"keys":[{"kty":"XYZ","kid":"kid"}]}`))
	defer ts.Close()
	manager, err := NewManager(ts.URL)
	require.NoError(t, err)

	_, err = manager.FetchKey(context.Background(), "kid", nil)
	require.ErrorIs(t, err, ErrUnavailable)
	require.ErrorIs(t, err, errConvert)
	require.False(t, errors.Is(err, ErrPublicKeyNotFound))
}
