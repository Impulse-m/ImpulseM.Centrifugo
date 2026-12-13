package configtypes

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveRPCMethodCredentialPrecedence(t *testing.T) {
	t.Run("built-in default is bearer", func(t *testing.T) {
		credential := ResolveRPCMethodCredential(RPCMethod{}, RPCTarget{}, RPCMethodDefaults{})
		require.Equal(t, RPCCredentialBearer, credential)
	})

	t.Run("defaults apply when method and target are empty", func(t *testing.T) {
		defaults := RPCMethodDefaults{Credential: RPCCredentialIdentity}
		credential := ResolveRPCMethodCredential(RPCMethod{}, RPCTarget{}, defaults)
		require.Equal(t, RPCCredentialIdentity, credential)
	})

	t.Run("target wins over defaults", func(t *testing.T) {
		target := RPCTarget{Credential: RPCCredentialBearer}
		defaults := RPCMethodDefaults{Credential: RPCCredentialIdentity}
		credential := ResolveRPCMethodCredential(RPCMethod{}, target, defaults)
		require.Equal(t, RPCCredentialBearer, credential)
	})

	t.Run("method wins over target and defaults", func(t *testing.T) {
		method := RPCMethod{Credential: RPCCredentialIdentity}
		target := RPCTarget{Credential: RPCCredentialBearer}
		defaults := RPCMethodDefaults{Credential: RPCCredentialBearer}
		credential := ResolveRPCMethodCredential(method, target, defaults)
		require.Equal(t, RPCCredentialIdentity, credential)
	})
}

func TestRPCIdentityReservedClaims(t *testing.T) {
	require.Equal(t, []string{"iss", "aud", "sub", "auth_class", "iat", "exp", "nbf"}, RPCIdentityReservedClaims)
}
