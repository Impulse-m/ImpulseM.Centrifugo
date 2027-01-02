package app

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/confighelpers"
	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
	"github.com/centrifugal/centrifugo/v6/internal/natsbroker"
	"github.com/centrifugal/centrifugo/v6/internal/pgstreambroker"
	"github.com/centrifugal/centrifugo/v6/internal/service"

	"github.com/centrifugal/centrifuge"
	"github.com/rs/zerolog/log"
)

// namespaceEngines holds the named brokers, presence managers and map brokers which channels select with the
// broker_name, presence_manager_name and map.broker_name channel options. The maps are filled once, before the
// node runs, and never change after that, so the routing functions read them without a lock. A nil
// *namespaceEngines is valid: no namespace selects a named engine, and every method does nothing.
type namespaceEngines struct {
	cfgContainer *config.Container
	// record holds the engine selection of every namespace name seen since startup, see config.NamespaceEnginesRecord.
	record           *config.NamespaceEnginesRecord
	brokers          map[string]centrifuge.Broker
	presenceManagers map[string]centrifuge.PresenceManager
	mapBrokers       map[string]centrifuge.MapBroker
	// brokerPresence are the presence managers which follow a named broker, by the name of the broker. Join and leave
	// messages go through the presence manager of a channel, see config.NamedBrokersLeadPresence.
	brokerPresence map[string]centrifuge.PresenceManager
	// redisShards are the Redis connections of the named Redis brokers, presence managers and map brokers. None of
	// them closes its shards, so the engines close them.
	redisShards         []*centrifuge.RedisShard
	closeTimeout        time.Duration
	routeBrokers        bool
	routePresence       bool
	routeMap            bool
	brokersLeadPresence bool
}

// namespaceEnginesService closes the named engines when the service stops.
type namespaceEnginesService struct {
	engines *namespaceEngines
}

// newNamespaceEngines returns nil when no enabled entry of brokers, presence_managers or map_brokers exists.
// Otherwise it returns the engines which create and route them.
func newNamespaceEngines(cfgContainer *config.Container) *namespaceEngines {
	cfg := cfgContainer.Config()

	// Routing hooks are set for each kind with an enabled entry, not only for the kinds which a namespace
	// selects at startup: a reload may add a namespace which selects an existing entry. The validation
	// guarantees that a selection names an enabled entry, so the entries are the whole condition.
	routeBrokers, routePresence, routeMap := config.EnabledEngineKinds(cfg)
	if !routeBrokers && !routePresence && !routeMap {
		return nil
	}
	// Channels on a memory broker keep the default presence manager, so memory brokers alone need no presence hook.
	brokersLeadPresence := config.NamedBrokersLeadPresence(cfg) && slices.ContainsFunc(cfg.Brokers, func(entry configtypes.NamedBroker) bool {
		return entry.Enabled && entry.Type != "memory"
	})
	return &namespaceEngines{
		cfgContainer:        cfgContainer,
		record:              config.NewNamespaceEnginesRecord(cfg),
		brokers:             make(map[string]centrifuge.Broker),
		presenceManagers:    make(map[string]centrifuge.PresenceManager),
		mapBrokers:          make(map[string]centrifuge.MapBroker),
		brokerPresence:      make(map[string]centrifuge.PresenceManager),
		closeTimeout:        cfg.Shutdown.Timeout.ToDuration(),
		routeBrokers:        routeBrokers,
		routePresence:       routePresence || brokersLeadPresence,
		routeMap:            routeMap,
		brokersLeadPresence: brokersLeadPresence,
	}
}

// nodeConfig sets the routing hooks of the node config. A hook is set for each kind which has an enabled entry,
// so a reload may route a namespace to that entry. Once set, the hook costs one channel options lookup for every
// channel operation, including the channels of namespaces which select no entry. A kind without an enabled entry
// gets no hook and costs nothing.
func (e *namespaceEngines) nodeConfig(cfg *centrifuge.Config) {
	if e == nil {
		return
	}
	if e.routeBrokers {
		cfg.GetBroker = e.broker
	}
	if e.routePresence {
		cfg.GetPresenceManager = e.presenceManager
	}
	if e.routeMap {
		cfg.Map.GetMapBroker = e.mapBroker
	}
}

// checkReload refuses a reload which changes the routing of the named engines, see config.CheckNamespaceEnginesReload.
// A nil *namespaceEngines has no record, so it still refuses a reload which enables an entry.
func (e *namespaceEngines) checkReload(oldCfg config.Config, newCfg config.Config) error {
	var record *config.NamespaceEnginesRecord
	if e != nil {
		record = e.record
	}
	return config.CheckNamespaceEnginesReload(oldCfg, newCfg, record)
}

// commitReload records the namespaces of a reload which has been applied.
func (e *namespaceEngines) commitReload(newCfg config.Config) {
	if e == nil {
		return
	}
	e.record.Commit(newCfg)
}

// create creates every enabled entry of brokers and presence_managers. Entries are created even when no
// namespace selects them yet, so their connections are checked at startup.
func (e *namespaceEngines) create(node *centrifuge.Node, cfgContainer *config.Container) error {
	if e == nil {
		return nil
	}
	cfg := cfgContainer.Config()
	for _, entry := range cfg.Brokers {
		if !entry.Enabled {
			continue
		}
		broker, redisShards, mode, err := createNamedBroker(node, cfgContainer, entry)
		e.redisShards = append(e.redisShards, redisShards...)
		if err != nil {
			return fmt.Errorf("brokers[%s]: %w", entry.Name, err)
		}
		e.brokers[entry.Name] = broker
		if err := e.createBrokerPresence(node, entry, broker, redisShards); err != nil {
			return fmt.Errorf("brokers[%s]: %w", entry.Name, err)
		}
		logEngineCreated("broker", entry.Name, entry.Type, mode)
	}
	for _, entry := range cfg.PresenceManagers {
		if !entry.Enabled {
			continue
		}
		presenceManager, redisShards, mode, err := createNamedPresenceManager(node, cfgContainer, entry)
		e.redisShards = append(e.redisShards, redisShards...)
		if err != nil {
			return fmt.Errorf("presence_managers[%s]: %w", entry.Name, err)
		}
		e.presenceManagers[entry.Name] = presenceManager
		logEngineCreated("presence_manager", entry.Name, entry.Type, mode)
	}
	for _, entry := range cfg.MapBrokers {
		if !entry.Enabled {
			continue
		}
		mapBroker, redisShards, mode, err := createMapBroker(node, entry.MapBroker)
		e.redisShards = append(e.redisShards, redisShards...)
		if err != nil {
			return fmt.Errorf("map_brokers[%s]: %w", entry.Name, err)
		}
		e.mapBrokers[entry.Name] = mapBroker
		logEngineCreated("map_broker", entry.Name, entry.Type, mode)
	}
	return nil
}

// logEngineCreated logs a named engine which create has created. kind is the list which holds the entry, and mode
// is the connection mode of its Redis shards, if any.
func logEngineCreated(kind string, name string, typ string, mode string) {
	log.Info().
		Str("kind", kind).
		Str("name", name).
		Str("type", typ).
		Str("mode", mode).
		Msg("namespace engine created")
}

// run registers the event handler of every named broker, presence manager and map broker. It must be called after the
// node runs: the default ones are registered by the node itself.
func (e *namespaceEngines) run(node *centrifuge.Node) error {
	if e == nil {
		return nil
	}
	for name, broker := range e.brokers {
		if err := broker.RegisterEventHandler(node); err != nil {
			return fmt.Errorf("error running broker %s: %w", name, err)
		}
	}
	for name, presenceManager := range e.brokerPresence {
		if err := presenceManager.RegisterEventHandler(node); err != nil {
			return fmt.Errorf("error running presence manager of broker %s: %w", name, err)
		}
	}
	for name, presenceManager := range e.presenceManagers {
		if err := presenceManager.RegisterEventHandler(node); err != nil {
			return fmt.Errorf("error running presence manager %s: %w", name, err)
		}
	}
	for name, mapBroker := range e.mapBrokers {
		if err := mapBroker.RegisterEventHandler(node); err != nil {
			return fmt.Errorf("error running map broker %s: %w", name, err)
		}
	}
	return nil
}

// service returns the service which closes the named engines when the application shuts down.
func (e *namespaceEngines) service() service.Service {
	return &namespaceEnginesService{engines: e}
}

// Run waits for the context to be done, then closes the named engines.
func (s *namespaceEnginesService) Run(ctx context.Context) error {
	<-ctx.Done()
	s.engines.close()
	return ctx.Err()
}

// close closes the named brokers and presence managers within the shutdown timeout, then the Redis connections
// of the named Redis brokers and presence managers.
func (e *namespaceEngines) close() {
	if e == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), e.closeTimeout)
	defer cancel()
	closeEngines(ctx, "broker presence_manager", e.brokerPresence)
	closeEngines(ctx, "broker", e.brokers)
	closeEngines(ctx, "presence_manager", e.presenceManagers)
	closeEngines(ctx, "map_broker", e.mapBrokers)
	for _, shard := range e.redisShards {
		shard.Close()
	}
}

// closeEngines closes each named engine of the map which implements centrifuge.Closer. An error is logged, and the
// other engines are still closed.
func closeEngines[T any](ctx context.Context, kind string, engines map[string]T) {
	for name, engine := range engines {
		closer, ok := any(engine).(centrifuge.Closer)
		if !ok {
			continue
		}
		if err := closer.Close(ctx); err != nil {
			log.Error().Err(err).Str("kind", kind).Str("name", name).Msg("error closing namespace engine")
		}
	}
}

// broker returns the named broker which the channel selects with broker_name. It returns false for
// channels whose namespace selects no named broker, and it does not allocate.
func (e *namespaceEngines) broker(ch string) (centrifuge.Broker, bool) {
	if e == nil {
		return nil, false
	}
	// ChannelOptionsRef never fails, so the lookup has no error to handle.
	chOpts, ok, _ := e.cfgContainer.ChannelOptionsRef(ch)
	if !ok || chOpts.BrokerName == "" {
		return nil, false
	}
	broker, ok := e.brokers[chOpts.BrokerName]
	return broker, ok
}

// presenceManager returns the named presence manager which the channel selects with
// presence_manager_name, or the one which follows the named broker of the channel. It returns false for channels
// which use the default presence manager, and it does not allocate.
func (e *namespaceEngines) presenceManager(ch string) (centrifuge.PresenceManager, bool) {
	if e == nil {
		return nil, false
	}
	// ChannelOptionsRef never fails, so the lookup has no error to handle.
	chOpts, ok, _ := e.cfgContainer.ChannelOptionsRef(ch)
	if !ok {
		return nil, false
	}
	if chOpts.PresenceManagerName == "" {
		presenceManager, ok := e.brokerPresence[chOpts.BrokerName]
		return presenceManager, ok
	}
	presenceManager, ok := e.presenceManagers[chOpts.PresenceManagerName]
	return presenceManager, ok
}

// mapBroker returns the named map broker which the channel selects with map.broker_name. It returns false for
// channels whose namespace selects none, and it does not allocate.
func (e *namespaceEngines) mapBroker(ch string) (centrifuge.MapBroker, bool) {
	if e == nil {
		return nil, false
	}
	// ChannelOptionsRef never fails, so the lookup has no error to handle.
	chOpts, ok, _ := e.cfgContainer.ChannelOptionsRef(ch)
	if !ok || chOpts.Map.BrokerName == "" {
		return nil, false
	}
	mapBroker, ok := e.mapBrokers[chOpts.Map.BrokerName]
	return mapBroker, ok
}

// createBrokerPresence creates the presence manager which follows the named broker, when the channels on it need one,
// see config.NamedBrokersLeadPresence. It is the one which the default broker of the same type would get. Channels on a
// memory broker use the default presence manager: both are local to the node.
func (e *namespaceEngines) createBrokerPresence(
	node *centrifuge.Node,
	entry configtypes.NamedBroker,
	broker centrifuge.Broker,
	redisShards []*centrifuge.RedisShard,
) error {
	if !e.brokersLeadPresence {
		return nil
	}
	var presenceManager centrifuge.PresenceManager
	var err error
	switch b := broker.(type) {
	case *centrifuge.RedisBroker:
		presenceManager, err = confighelpers.CentrifugeRedisPresenceManager(
			node, entry.Redis.Prefix, redisShards, configtypes.RedisPresenceManagerCommon{}, confighelpers.OrderedPresence{}, entry.Name)
	case *natsbroker.NatsBroker:
		presenceManager, err = natsbroker.NewPresenceManager(node, b, orderedPresenceCheck(e.cfgContainer))
	case *pgstreambroker.PostgresStreamBroker:
		presenceManager, err = pgstreambroker.NewPresenceManager(node, b, orderedPresenceCheck(e.cfgContainer))
	default:
		return nil
	}
	if err != nil {
		return fmt.Errorf("error creating presence manager: %w", err)
	}
	e.brokerPresence[entry.Name] = presenceManager
	return nil
}

// createNamedBroker creates a named broker by its type. It returns the Redis shards it created, which the caller closes
// at shutdown, and the connection mode for logging.
func createNamedBroker(
	node *centrifuge.Node,
	cfgContainer *config.Container,
	entry configtypes.NamedBroker,
) (centrifuge.Broker, []*centrifuge.RedisShard, string, error) {
	switch entry.Type {
	case "memory":
		broker, err := createMemoryBroker(node)
		if err != nil {
			return nil, nil, "", err
		}
		return broker, nil, "", nil
	case "redis":
		broker, redisShards, mode, err := createNamedRedisBroker(node, entry.Name, entry.Redis)
		if err != nil {
			return nil, redisShards, mode, err
		}
		return broker, redisShards, mode, nil
	case "nats":
		broker, err := natsBrokerFrom(node, cfgContainer, entry.Nats)
		if err != nil {
			return nil, nil, "", err
		}
		return broker, nil, "nats", nil
	case "postgres":
		broker, err := createPostgresStreamBroker(node, entry.Postgres)
		if err != nil {
			return nil, nil, "", err
		}
		return broker, nil, "postgres", nil
	default:
		return nil, nil, "", fmt.Errorf("unknown broker type: %s", entry.Type)
	}
}

// createNamedRedisBroker creates a Redis broker on its own Redis shards. It returns the shards, which the caller
// closes or keeps, and the connection mode for logging. name labels the broker in metrics.
func createNamedRedisBroker(
	node *centrifuge.Node,
	name string,
	redisCfg configtypes.RedisBroker,
) (*centrifuge.RedisBroker, []*centrifuge.RedisShard, string, error) {
	redisShards, mode, err := confighelpers.CentrifugeRedisShards(node, redisCfg.Redis)
	if err != nil {
		return nil, nil, "", fmt.Errorf("error creating Redis shards: %w", err)
	}
	broker, err := confighelpers.CentrifugeRedisBroker(
		node, redisCfg.Prefix, redisShards, redisCfg.RedisBrokerCommon, false, name)
	if err != nil {
		return nil, redisShards, mode, fmt.Errorf("error creating Redis broker: %w", err)
	}
	return broker, redisShards, mode, nil
}

// natsBrokerFrom creates a Nats broker with the settings of natsCfg, which applies publication_data_format of
// the channels to the messages of raw mode. The default broker and the named brokers use it.
func natsBrokerFrom(
	node *centrifuge.Node,
	cfgContainer *config.Container,
	natsCfg configtypes.NatsBroker,
) (*natsbroker.NatsBroker, error) {
	broker, err := natsbroker.New(node, natsCfg)
	if err != nil {
		return nil, err
	}
	broker.SetRawModeDataCheck(rawModeDataCheck(cfgContainer))
	return broker, nil
}

// createNamedPresenceManager creates a named presence manager by its type. It returns the Redis shards it
// created, which the caller closes at shutdown, and the connection mode for logging.
func createNamedPresenceManager(
	node *centrifuge.Node,
	cfgContainer *config.Container,
	entry configtypes.NamedPresenceManager,
) (centrifuge.PresenceManager, []*centrifuge.RedisShard, string, error) {
	switch entry.Type {
	case "memory":
		presenceManager, err := createMemoryPresenceManager(node, orderedPresenceCheck(cfgContainer))
		if err != nil {
			return nil, nil, "", err
		}
		return presenceManager, nil, "", nil
	case "redis":
		ordered := confighelpers.OrderedPresence{
			Check:      orderedPresenceCheck(cfgContainer),
			Configured: cfgContainer.Config().NamedPresenceOrdered(entry.Name),
		}
		return createNamedRedisPresenceManager(node, entry.Name, entry.Redis, ordered)
	default:
		return nil, nil, "", fmt.Errorf("unknown presence manager type: %s", entry.Type)
	}
}

// createNamedRedisPresenceManager creates a Redis presence manager on its own Redis shards. It returns the shards,
// which the caller closes or keeps, and the connection mode for logging. name labels the presence manager in metrics.
func createNamedRedisPresenceManager(
	node *centrifuge.Node,
	name string,
	redisCfg configtypes.RedisPresenceManager,
	ordered confighelpers.OrderedPresence,
) (centrifuge.PresenceManager, []*centrifuge.RedisShard, string, error) {
	redisShards, mode, err := confighelpers.CentrifugeRedisShards(node, redisCfg.Redis)
	if err != nil {
		return nil, nil, "", fmt.Errorf("error creating Redis shards: %w", err)
	}
	presenceManager, err := confighelpers.CentrifugeRedisPresenceManager(
		node, redisCfg.Prefix, redisShards, redisCfg.RedisPresenceManagerCommon, ordered, name)
	if err != nil {
		return nil, redisShards, mode, fmt.Errorf("error creating Redis presence manager: %w", err)
	}
	return presenceManager, redisShards, mode, nil
}
