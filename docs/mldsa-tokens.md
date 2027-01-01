# ML-DSA tokens

Tracking issue: [#35](https://github.com/Impulse-m/ImpulseM.Centrifugo/issues/35). Connection and subscription tokens can be signed with ML-DSA (FIPS 204), as RFC 9964 defines it for JOSE: the JWS algorithms `ML-DSA-44`, `ML-DSA-65` and `ML-DSA-87`, and the JWK key type `AKP`. An ML-DSA token is verified with a public key only, so every service which verifies tokens can not mint them. Ed25519 and RSA tokens are not quantum-safe: a key of those kinds lets anyone who holds it forge tokens for any user once a cryptographically relevant quantum computer exists.

The feature is off by default. Nothing changes until an ML-DSA key is configured, or an ML-DSA key is published by a JWKS endpoint.

ML-DSA is not available under the Go FIPS 140-3 module v1.0.0: keys fail to parse there.

## Static keys

Set `mldsa_public_keys` on `client.token`:

```json
{
  "client": {
    "token": {
      "mldsa_public_keys": [
        {"kid": "2026-12", "public_key": "-----BEGIN PUBLIC KEY-----\n...\n-----END PUBLIC KEY-----"}
      ]
    }
  }
}
```

Subscription tokens are verified with the keys of `client.token`, unless they have a config of their own. For separate keys, turn on `client.subscription_token.enabled` and set `mldsa_public_keys` directly on `client.subscription_token`:

```json
{
  "client": {
    "subscription_token": {
      "enabled": true,
      "mldsa_public_keys": [
        {"kid": "s1", "public_key": "-----BEGIN PUBLIC KEY-----\n...\n-----END PUBLIC KEY-----"}
      ]
    }
  }
}
```

There is no `token` object under `client.subscription_token`. Keys set under one are not loaded, and the server only logs a warning about the unknown key. `centrifugo checkconfig --strict` fails on it.

* `public_key` is a PEM PKIX `PUBLIC KEY` of ML-DSA-44, ML-DSA-65 or ML-DSA-87. Any other key is a config error naming the index and the kid.
* `kid` is required when more than one key is configured, and must be unique in the list. A `kid` which `ed25519_public_keys` uses is refused too.
* A token selects its key by the `kid` header. A token without `kid` is accepted only when exactly one ML-DSA key is configured, and a single key without `kid` is selected by any `kid`.
* An ML-DSA key can not be combined with `jwks_public_endpoint`.
* The environment variable is the JSON array: `CENTRIFUGO_CLIENT_TOKEN_MLDSA_PUBLIC_KEYS`, and `CENTRIFUGO_CLIENT_SUBSCRIPTION_TOKEN_MLDSA_PUBLIC_KEYS` for separate subscription keys.
* Startup logs `enabled ML-DSA verifiers` with the number of keys. Reload swaps the keys with the rest of the token config.

## JWKS keys of type AKP

A JWKS endpoint may publish ML-DSA keys next to its other keys:

```json
{"kty": "AKP", "alg": "ML-DSA-65", "kid": "2026-12", "use": "sig", "pub": "<base64url, no padding>"}
```

* `alg` is required and must be exactly one of the three names. The `alg` of a token must equal the `alg` of its key.
* `pub` is the raw public key in unpadded base64url. A padded value, or one outside the URL alphabet, is rejected.
* A key which carries `priv` is skipped. A public key must not carry a private part, and the verifier never reads it.
* The `use` filter applies: only `"sig"` keys are used.

A key which can't be used is skipped and the rest of the set is kept. Before this, one unknown key type failed the whole set. A skipped `kid` is treated as absent from the set. If the set has keys and none of them can be used, the fetch fails as before and the keys fetched earlier keep serving until the endpoint can be read again. Duplicate kids in a set are logged, and the last key wins.

## Rotation from Ed25519

Both kinds of keys can be accepted at the same time: an EdDSA token is checked only against the Ed25519 keys, and an ML-DSA token only against the ML-DSA keys. Neither falls through to the other. To rotate:

1. Add the ML-DSA key to `mldsa_public_keys` on every node, and reload. Tokens of both kinds are accepted.
2. Start issuing ML-DSA tokens.
3. When the Ed25519 tokens have expired, remove `ed25519_public_keys`.

With a JWKS endpoint, publish the AKP key in the set and keep the Ed25519 key in it until the rotation is done.

## Token size

A token grows over its unsigned part by about 3.2 KB (ML-DSA-44), 4.4 KB (ML-DSA-65) or 6.2 KB (ML-DSA-87): the signatures are 2420, 3309 and 4627 bytes. All of them fit the default WebSocket message size limit of 65536 bytes (`websocket.message_size_limit`).

Transports which carry the connect request in a GET query string put the token into the URL. Proxies and load balancers log URLs, and with nginx defaults (an 8 KB request line) an ML-DSA-87 token can hit `414 Request-URI Too Large`. Prefer the transports which send the token in the body, and ML-DSA-44 where the URL is unavoidable.

## Scope

* Composite signatures (ML-DSA-44 with Ed25519, `draft-ietf-jose-pq-composite-sigs`) are not supported. Revisit when it is an RFC.
* Token issuing (`gentoken` and similar), HTTP and gRPC API authentication, and proxy authentication do not use ML-DSA.
* The client SDKs treat tokens as opaque strings and need no change.
