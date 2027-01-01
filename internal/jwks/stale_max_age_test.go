package jwks

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/rakutentech/jwk-go/jwk"
	"github.com/stretchr/testify/require"
)

// advance makes the cache see d more time passed. Only for caches whose cleanup does not run during the test.
func advance(cache *TTLCache, d time.Duration) {
	cache.epoch = cache.epoch.Add(-d)
}

// A stale key is returned while younger than the limit, and Get finds it again for the retry interval.
func TestTTLCacheStaleMaxAgeKeepsKeyWithinLimit(t *testing.T) {
	cache := NewTTLCache(5 * time.Minute)
	t.Cleanup(func() { _ = cache.Stop() })
	require.NoError(t, cache.Add("kid", &JWK{JWK: &jwk.JWK{Kid: "kid"}}))

	advance(cache, 10*time.Minute)
	_, err := cache.Get("kid")
	require.ErrorIs(t, err, ErrCacheNotFound)

	key, err := cache.GetStale("kid", time.Minute, time.Hour)
	require.NoError(t, err)
	require.Equal(t, "kid", key.Kid)
	key, err = cache.Get("kid")
	require.NoError(t, err)
	require.Equal(t, "kid", key.Kid)
}

// Get does not find a stale key past the limit, even when the retry interval would reach further.
func TestTTLCacheStaleMaxAgeCapsRetryAfter(t *testing.T) {
	cache := NewTTLCache(5 * time.Minute)
	t.Cleanup(func() { _ = cache.Stop() })
	require.NoError(t, cache.Add("kid", &JWK{JWK: &jwk.JWK{Kid: "kid"}}))

	advance(cache, 59*time.Minute+30*time.Second)
	key, err := cache.GetStale("kid", time.Minute, time.Hour)
	require.NoError(t, err)
	require.Equal(t, "kid", key.Kid)

	// Without the cap Get would find the key until 60m30s.
	advance(cache, 45*time.Second)
	_, err = cache.Get("kid")
	require.ErrorIs(t, err, ErrCacheNotFound)
	_, err = cache.GetStale("kid", time.Minute, time.Hour)
	require.ErrorIs(t, err, ErrCacheKeyTooOld)
}

// Zero maxAge means no limit.
func TestTTLCacheStaleMaxAgeZeroHasNoLimit(t *testing.T) {
	cache := NewTTLCache(5 * time.Minute)
	t.Cleanup(func() { _ = cache.Stop() })
	require.NoError(t, cache.Add("kid", &JWK{JWK: &jwk.JWK{Kid: "kid"}}))

	advance(cache, 1000*time.Hour)
	key, err := cache.GetStale("kid", time.Minute, 0)
	require.NoError(t, err)
	require.Equal(t, "kid", key.Kid)
}

// A limit too large to be reached does not refuse the key, and the limit does not overflow.
func TestTTLCacheStaleMaxAgeHugeLimit(t *testing.T) {
	cache := NewTTLCache(5 * time.Minute)
	t.Cleanup(func() { _ = cache.Stop() })
	require.NoError(t, cache.Add("kid", &JWK{JWK: &jwk.JWK{Kid: "kid"}}))

	advance(cache, 1000*time.Hour)
	key, err := cache.GetStale("kid", time.Minute, time.Duration(math.MaxInt64))
	require.NoError(t, err)
	require.Equal(t, "kid", key.Kid)
}

// Adding the key again starts its age over.
func TestTTLCacheStaleMaxAgeResetByAdd(t *testing.T) {
	cache := NewTTLCache(5 * time.Minute)
	t.Cleanup(func() { _ = cache.Stop() })
	require.NoError(t, cache.ReplacePrefix("kid", map[string]*JWK{"kid": {JWK: &jwk.JWK{Kid: "kid"}}}))

	advance(cache, 50*time.Minute)
	require.NoError(t, cache.ReplacePrefix("kid", map[string]*JWK{"kid": {JWK: &jwk.JWK{Kid: "kid"}}}))

	// 70 minutes since the first add, 20 since the second.
	advance(cache, 20*time.Minute)
	key, err := cache.GetStale("kid", time.Minute, time.Hour)
	require.NoError(t, err)
	require.Equal(t, "kid", key.Kid)
}

// A refused GetStale does not count as a use, so the key is removed by cleanup once the TTL passed since its
// last successful use, although refused lookups kept coming.
func TestTTLCacheStaleMaxAgeRefusedLookupIsNotUse(t *testing.T) {
	cache := NewTTLCache(5 * time.Minute)
	t.Cleanup(func() { _ = cache.Stop() })
	require.NoError(t, cache.Add("kid", &JWK{JWK: &jwk.JWK{Kid: "kid"}}))

	for i := 0; i < 3; i++ {
		advance(cache, 35*time.Minute)
		_, err := cache.GetStale("kid", time.Minute, 30*time.Minute)
		require.ErrorIs(t, err, ErrCacheKeyTooOld)
	}

	cache.cleanup()
	require.False(t, cache.has("kid"))
}

// While the endpoint is down, a key younger than the limit keeps being used, and an older one is refused with
// an error which wraps ErrUnavailable and the fetch error. Once the endpoint is back, the key is fetched again.
func TestManagerFetchKey_StaleMaxAgeRefusesOldKey(t *testing.T) {
	_, pubKey, err := randomKeys(0)
	require.NoError(t, err)
	ts := newRotatingJWKSServer(t, testKey{"kid", pubKey})
	manager, err := NewManager(ts.URL, WithStaleMaxAge(time.Hour))
	require.NoError(t, err)
	t.Cleanup(func() { _ = manager.Close() })
	manager.refetchInterval = 0
	cache := manager.cache.(*TTLCache)
	ctx := context.Background()

	_, err = manager.FetchKey(ctx, "kid", nil)
	require.NoError(t, err)

	ts.setDown()
	advance(cache, 30*time.Minute)
	key, err := manager.FetchKey(ctx, "kid", nil)
	require.NoError(t, err)
	require.Equal(t, "kid", key.Kid)

	advance(cache, 31*time.Minute)
	_, err = manager.FetchKey(ctx, "kid", nil)
	require.ErrorIs(t, err, ErrUnavailable)
	require.ErrorIs(t, err, errUnexpectedStatusCode)
	require.NotErrorIs(t, err, ErrPublicKeyNotFound)
	require.ErrorContains(t, err, "older than 1h0m0s")

	ts.setKeys(testKey{"kid", pubKey})
	key, err = manager.FetchKey(ctx, "kid", nil)
	require.NoError(t, err)
	require.Equal(t, pubKey.N, parseRSA(t, key).N)
}

// Without the option, a key is used however long the endpoint is down.
func TestManagerFetchKey_StaleWithoutMaxAgeHasNoLimit(t *testing.T) {
	_, pubKey, err := randomKeys(0)
	require.NoError(t, err)
	ts := newRotatingJWKSServer(t, testKey{"kid", pubKey})
	manager, err := NewManager(ts.URL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = manager.Close() })
	manager.refetchInterval = 0
	cache := manager.cache.(*TTLCache)
	ctx := context.Background()

	_, err = manager.FetchKey(ctx, "kid", nil)
	require.NoError(t, err)

	ts.setDown()
	advance(cache, 1000*time.Hour)
	key, err := manager.FetchKey(ctx, "kid", nil)
	require.NoError(t, err)
	require.Equal(t, pubKey.N, parseRSA(t, key).N)
}
