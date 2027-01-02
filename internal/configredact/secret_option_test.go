package configredact

import (
	"encoding/json"
	"testing"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

// An option of type configtypes.Secret is a struct, but it is shown as the secret it holds: whether it is set, and a
// peek of it only when asked.
func TestSecretOptionIsShownAsSecret(t *testing.T) {
	type cfg struct {
		Key   configtypes.Secret `json:"key"`
		Empty configtypes.Secret `json:"empty"`
	}
	effective := cfg{Key: configtypes.NewSecret("8a61bf3d-1a1a-410f-8185-b6582c530e852s")}

	resp := Build(effective, cfg{}, Options{})
	key := find(resp.Fields, "key")
	require.NotNil(t, key)
	require.Equal(t, "secret", key.Kind)
	require.True(t, *key.Set)
	require.True(t, key.Overridden)
	require.Nil(t, key.Display)
	empty := find(resp.Fields, "empty")
	require.NotNil(t, empty)
	require.Equal(t, "secret", empty.Kind)
	require.False(t, *empty.Set)
	require.False(t, empty.Overridden)
	encoded, err := json.Marshal(resp)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "1a1a")

	resp = Build(effective, cfg{}, Options{Peek: true})
	key = find(resp.Fields, "key")
	require.NotNil(t, key)
	require.NotNil(t, key.Display)
	require.Equal(t, maskSecret("8a61bf3d-1a1a-410f-8185-b6582c530e852s"), *key.Display)
}
