package config

import (
	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/go-viper/mapstructure/v2"
)

// decodeHooks returns the viper decode hooks used for every config source: the main
// config file and the RPC registry file. Durations are read from strings like "5s".
// References to environment variables in strings are handled by expand.
func decodeHooks(expand configtypes.ExpandFunc) mapstructure.DecodeHookFunc {
	return mapstructure.ComposeDecodeHookFunc(
		configtypes.StringEnvVarsHookFunc(expand), // First: the next ones get the value.
		mapstructure.StringToTimeDurationHookFunc(),
		configtypes.StringToDurationHookFunc(),
		configtypes.StringToPEMDataHookFunc(),
		configtypes.StringToSecretHookFunc(expand),
		configtypes.StringToMapStringStringHookFunc(expand),
		configtypes.StringToStringKeyValuesHookFunc(expand),
		configtypes.ExpandedMapHookFunc(),
	)
}
