package configtypes

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMLDSAPublicKeys_Decode(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected MLDSAPublicKeys
		wantErr  bool
	}{
		{
			name:     "empty value leaves the slice as it is",
			input:    "",
			expected: nil,
		},
		{
			name:     "JSON array",
			input:    `[{"kid":"k1","public_key":"key1"},{"kid":"k2","public_key":"key2"}]`,
			expected: MLDSAPublicKeys{{KID: "k1", PublicKey: "key1"}, {KID: "k2", PublicKey: "key2"}},
		},
		{
			name:    "invalid JSON is refused",
			input:   `[{"kid":"k1"`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var keys MLDSAPublicKeys
			err := keys.Decode(tt.input)
			if tt.wantErr {
				require.Error(t, err)
				// The error must not repeat the value, it can be a key.
				require.NotContains(t, err.Error(), "k1")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, keys)
		})
	}
}
