package client

import (
	"github.com/centrifugal/centrifugo/v6/internal/jwtverify"
	"github.com/centrifugal/centrifugo/v6/internal/rpcidentity"
	"github.com/centrifugal/centrifugo/v6/internal/rpcregistry"

	"github.com/centrifugal/centrifuge"
	"github.com/rs/zerolog/log"
)

// SetRPCIdentity sets the signer of the identity credential, nil when the identity is off, and whether connections keep
// no raw token. Both are read at start, so a reload does not change them. Must be called before Setup.
func (h *Handler) SetRPCIdentity(signer *rpcidentity.Signer, dropBearerTokens bool) {
	h.identitySigner = signer
	h.dropBearerTokens = dropBearerTokens
}

// keptCredentials returns the credentials a connection keeps for the RPC method registry, for the verified token it
// holds, as the authorization header values a call forwards: "Bearer <token>", and the stored identity. Building the
// bearer value here, once per token, keeps the concatenation off the call path. Nothing is kept when the registry is
// disabled or the connection has no token. The token is kept unless the handler drops bearer tokens. The identity is
// signed when a signer is set, from the claims of verified. Its auth class is set only under an auth class claim, which
// is the claim argument. A signing error is returned, and nothing is kept.
func (h *Handler) keptCredentials(
	token string,
	verified jwtverify.ConnectToken,
	class rpcregistry.AuthClass,
	claim string,
) (string, *string, error) {
	if !h.rpcRegistry.Enabled() || token == "" {
		return "", nil, nil
	}
	var bearer string
	if !h.dropBearerTokens {
		bearer = "Bearer " + token
	}
	if h.identitySigner == nil {
		return bearer, nil, nil
	}
	var authClass string
	if claim != "" {
		authClass = class.String()
	}
	identity, err := h.identitySigner.Sign(verified.UserID, authClass, verified.IssuedAt, verified.TokenExp, verified.IdentityClaims)
	if err != nil {
		return "", nil, err
	}
	return bearer, &identity, nil
}

// identityFailure logs a failure to sign the identity of the connection clientID, and returns the error the client gets.
// The log line carries the client id only, never the claims, the key or the identity.
func identityFailure(clientID string, err error) error {
	log.Error().Err(err).Str("client", clientID).Msg("error signing RPC registry identity")
	return centrifuge.ErrorInternal
}
