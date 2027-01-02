package config

import (
	"fmt"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
)

// Join and leave messages go through the presence manager of a channel. A channel on a named broker without a
// presence_manager_name uses the default presence manager. When that one is the memory presence manager of the engine,
// its messages would stay on the node, so the channel gets a presence manager which follows the named broker instead,
// as the default presence manager follows the default broker.

// NamedBrokersLeadPresence reports whether channels on a named broker get a presence manager which follows that broker:
// the default presence manager is the memory one of the engine, and no option chose it.
func NamedBrokersLeadPresence(c Config) bool {
	if c.PresenceManager.Enabled || c.Engine.Type != "memory" {
		return false
	}
	return !c.Broker.Enabled || c.Broker.Type == "memory"
}

// NamedPresenceOrdered reports whether a channel which selects the named presence manager has presence_ordered.
func (c Config) NamedPresenceOrdered(name string) bool {
	return c.anyPresenceOrdered(func(opts configtypes.ChannelOptions) bool {
		return opts.PresenceManagerName == name
	})
}

// anyPresenceOrdered reports whether presence_ordered is on in any channel options which match.
func (c Config) anyPresenceOrdered(match func(opts configtypes.ChannelOptions) bool) bool {
	if c.Channel.WithoutNamespace.PresenceOrdered && match(c.Channel.WithoutNamespace) {
		return true
	}
	for _, ns := range c.Channel.Namespaces {
		if ns.PresenceOrdered && match(ns.ChannelOptions) {
			return true
		}
	}
	return false
}

// usesDefaultPresenceManager reports whether channels with the options use the default presence manager.
func (c Config) usesDefaultPresenceManager(opts configtypes.ChannelOptions) bool {
	return opts.PresenceManagerName == "" && (opts.BrokerName == "" || !NamedBrokersLeadPresence(c))
}

// validateNamedPresenceOrdered is validatePresenceOrdered for the channels which do not use the default presence
// manager.
func (c Config) validateNamedPresenceOrdered() error {
	for _, pm := range c.PresenceManagers {
		if !pm.Enabled || pm.Type != "redis" || !c.NamedPresenceOrdered(pm.Name) {
			continue
		}
		if err := validateRedisPresenceOrdered(fmt.Sprintf("presence_managers %q redis", pm.Name), pm.Redis.RedisPresenceManagerCommon); err != nil {
			return err
		}
	}
	if !NamedBrokersLeadPresence(c) {
		return nil
	}
	for _, b := range c.Brokers {
		if !b.Enabled || b.Type != "redis" {
			continue
		}
		follows := c.anyPresenceOrdered(func(opts configtypes.ChannelOptions) bool {
			return opts.PresenceManagerName == "" && opts.BrokerName == b.Name
		})
		if follows {
			// The presence manager of the Redis broker has no options of its own.
			return fmt.Errorf("presence_ordered with the Redis broker %q requires presence_manager_name, with presence_leave_on_expire if it is a Redis one", b.Name)
		}
	}
	return nil
}
