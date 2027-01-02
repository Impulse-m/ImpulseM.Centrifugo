package config

import (
	"testing"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

// redisPresenceManagerWithLeave returns an enabled named Redis presence manager with the given leave and hash field
// TTL options.
func redisPresenceManagerWithLeave(name string, leaveOnExpire bool, hashFieldTTL bool) configtypes.NamedPresenceManager {
	var pm configtypes.NamedPresenceManager
	pm.Name = name
	pm.Enabled = true
	pm.Type = "redis"
	pm.Redis.RedisPresenceManagerCommon = configtypes.RedisPresenceManagerCommon{
		PresenceLeaveOnExpire: leaveOnExpire,
		PresenceHashFieldTTL:  hashFieldTTL,
	}
	return pm
}

// orderedPresenceNamespaces returns one namespace with presence and presence_ordered, and the given channel options
// which select the presence manager or the broker.
func orderedPresenceNamespaces(opts configtypes.ChannelOptions) configtypes.ChannelNamespaces {
	opts.Presence = true
	opts.PresenceOrdered = true
	return configtypes.ChannelNamespaces{
		{Name: "ord", ChannelOptions: opts},
	}
}

// TestNamedBrokersLeadPresence checks when channels on a named broker get a presence manager which follows that
// broker: only when the default presence manager is the memory one of a memory engine and no option replaces it.
func TestNamedBrokersLeadPresence(t *testing.T) {
	tests := []struct {
		name   string
		modify func(c *Config)
		want   bool
	}{
		{"memory engine alone", func(c *Config) {}, true},
		{"redis engine", func(c *Config) {
			c.Engine.Type = "redis"
		}, false},
		{"presence manager enabled", func(c *Config) {
			c.PresenceManager.Enabled = true
		}, false},
		{"default broker redis", func(c *Config) {
			c.Broker.Enabled = true
			c.Broker.Type = "redis"
		}, false},
		{"default broker nats", func(c *Config) {
			c.Broker.Enabled = true
			c.Broker.Type = "nats"
		}, false},
		{"default broker memory", func(c *Config) {
			c.Broker.Enabled = true
			c.Broker.Type = "memory"
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tt.modify(&cfg)
			require.Equal(t, tt.want, NamedBrokersLeadPresence(cfg))
		})
	}
}

// TestValidateNamedPresenceOrdered checks the presence_ordered channels which do not use the default presence
// manager: a named Redis presence manager needs presence_leave_on_expire and no hash field TTL, and a named Redis
// broker needs a presence manager of its own. Disabled entries and entries which no channel selects are not checked.
func TestValidateNamedPresenceOrdered(t *testing.T) {
	tests := []struct {
		name   string
		modify func(c *Config)
		err    string
	}{
		{"named redis presence manager without leave on expire", func(c *Config) {
			c.PresenceManagers = configtypes.NamedPresenceManagers{redisPresenceManagerWithLeave("pm", false, false)}
			c.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{PresenceManagerName: "pm"})
		}, `presence_managers "pm" redis.presence_leave_on_expire`},
		{"named redis presence manager with leave on expire", func(c *Config) {
			c.PresenceManagers = configtypes.NamedPresenceManagers{redisPresenceManagerWithLeave("pm", true, false)}
			c.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{PresenceManagerName: "pm"})
		}, ""},
		{"named redis presence manager with hash field ttl", func(c *Config) {
			c.PresenceManagers = configtypes.NamedPresenceManagers{redisPresenceManagerWithLeave("pm", true, true)}
			c.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{PresenceManagerName: "pm"})
		}, `presence_managers "pm" redis.presence_hash_field_ttl`},
		{"disabled named redis presence manager is not checked", func(c *Config) {
			pm := redisPresenceManagerWithLeave("pm", false, false)
			pm.Enabled = false
			c.PresenceManagers = configtypes.NamedPresenceManagers{pm}
			c.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{PresenceManagerName: "pm"})
		}, ""},
		{"named redis presence manager which no presence_ordered namespace selects is not checked", func(c *Config) {
			c.PresenceManagers = configtypes.NamedPresenceManagers{redisPresenceManagerWithLeave("pm", false, false)}
			c.Channel.Namespaces = configtypes.ChannelNamespaces{
				{Name: "plain", ChannelOptions: configtypes.ChannelOptions{PresenceManagerName: "pm", Presence: true}},
			}
		}, ""},
		{"named redis broker without presence manager name", func(c *Config) {
			c.Brokers = configtypes.NamedBrokers{namedRedisBroker("rb", "redis://127.0.0.1:6379", "rb")}
			c.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{BrokerName: "rb"})
		}, `presence_ordered with the Redis broker "rb" requires presence_manager_name`},
		{"named redis broker with a valid presence manager", func(c *Config) {
			c.Brokers = configtypes.NamedBrokers{namedRedisBroker("rb", "redis://127.0.0.1:6379", "rb")}
			c.PresenceManagers = configtypes.NamedPresenceManagers{redisPresenceManagerWithLeave("pm", true, false)}
			c.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{BrokerName: "rb", PresenceManagerName: "pm"})
		}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tt.modify(&cfg)
			err := cfg.validateNamedPresenceOrdered()
			if tt.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.err)
		})
	}
}

// TestHasPresenceOrderedSkipsNamedPresenceManager checks that a presence_ordered namespace which selects a named
// presence manager does not make the default presence manager ordered, and that one which uses the default presence
// manager does.
func TestHasPresenceOrderedSkipsNamedPresenceManager(t *testing.T) {
	cfg := DefaultConfig()
	cfg.PresenceManagers = configtypes.NamedPresenceManagers{redisPresenceManagerWithLeave("pm", true, false)}

	cfg.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{PresenceManagerName: "pm"})
	require.False(t, cfg.HasPresenceOrdered())

	cfg.Channel.Namespaces = orderedPresenceNamespaces(configtypes.ChannelOptions{})
	require.True(t, cfg.HasPresenceOrdered())
}
