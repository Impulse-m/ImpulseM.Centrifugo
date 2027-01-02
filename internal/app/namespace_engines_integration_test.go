//go:build integration

package app

import (
	"context"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/confighelpers"
	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/centrifugal/centrifuge"
	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

// countingBrokerEventHandler counts the publications which a broker receives.
type countingBrokerEventHandler struct {
	publications atomic.Int64
}

var _ centrifuge.BrokerEventHandler = (*countingBrokerEventHandler)(nil)

func (h *countingBrokerEventHandler) HandlePublication(_ string, _ *centrifuge.Publication, _ centrifuge.StreamPosition, _ bool, _ *centrifuge.Publication) error {
	h.publications.Add(1)
	return nil
}

func (h *countingBrokerEventHandler) HandleJoin(_ string, _ *centrifuge.ClientInfo) error {
	return nil
}

func (h *countingBrokerEventHandler) HandleLeave(_ string, _ *centrifuge.ClientInfo) error {
	return nil
}

func TestNamespaceEnginesRedisIntegration(t *testing.T) {
	ctx := context.Background()
	goroutinesBefore := runtime.NumGoroutine()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	defaultPrefix := "t-" + suffix + "-default"
	isoPrefix := "t-" + suffix + "-iso"
	redisAddress := []string{"redis://127.0.0.1:6379"}

	cfg := config.DefaultConfig()
	cfg.Engine.Type = "redis"
	cfg.Engine.Redis.Prefix = defaultPrefix
	cfg.Engine.Redis.Redis.Address = redisAddress
	var iso configtypes.NamedBroker
	iso.Name = "iso"
	iso.Enabled = true
	iso.Type = "redis"
	iso.Redis.Prefix = isoPrefix
	iso.Redis.Redis.Address = redisAddress
	cfg.Brokers = configtypes.NamedBrokers{iso}
	var presence configtypes.NamedPresenceManager
	presence.Name = "presence"
	presence.Enabled = true
	presence.Type = "redis"
	presence.Redis.Prefix = isoPrefix + "-presence"
	presence.Redis.Redis.Address = redisAddress
	cfg.PresenceManagers = configtypes.NamedPresenceManagers{presence}
	cfg.Channel.Namespaces = configtypes.ChannelNamespaces{
		{Name: "iso", ChannelOptions: configtypes.ChannelOptions{BrokerName: "iso", PresenceManagerName: "presence"}},
	}
	cfgContainer, err := config.NewContainer(cfg)
	require.NoError(t, err)

	engines := newNamespaceEngines(cfgContainer)
	nodeCfg := centrifuge.Config{Metrics: testNodeMetrics()}
	engines.nodeConfig(&nodeCfg)
	node, err := centrifuge.New(nodeCfg)
	require.NoError(t, err)
	defaultBroker, defaultPresenceManager, _, err := (&App{lifecycle: newLifecycle()}).createRedisEngine(node, cfgContainer)
	require.NoError(t, err)
	node.SetBroker(defaultBroker)
	node.SetPresenceManager(defaultPresenceManager)
	require.NoError(t, engines.create(node, cfgContainer))
	// One shard for the iso broker and one for the presence manager; both are closed by engines.close.
	require.Len(t, engines.redisShards, 2)
	require.NoError(t, node.Run())
	require.NoError(t, engines.run(node))
	goroutinesRunning := runtime.NumGoroutine()
	t.Cleanup(func() {
		_ = node.Shutdown(ctx)
		engines.close(context.Background())
	})

	// A second node with a broker on the iso prefix stands for a subscriber of iso:x: it receives each
	// publication which goes through the iso prefix, once per subscription.
	listenerNode, err := centrifuge.New(centrifuge.Config{Metrics: testNodeMetrics()})
	require.NoError(t, err)
	listenerShards, _, err := confighelpers.CentrifugeRedisShards(listenerNode, redisAddressConfig(redisAddress))
	require.NoError(t, err)
	listenerBroker, err := centrifuge.NewRedisBroker(listenerNode, centrifuge.RedisBrokerConfig{
		Shards: listenerShards,
		Prefix: isoPrefix,
	})
	require.NoError(t, err)
	handler := &countingBrokerEventHandler{}
	require.NoError(t, listenerBroker.RegisterEventHandler(handler))
	require.NoError(t, listenerBroker.Subscribe("iso:x"))
	t.Cleanup(func() {
		_ = listenerBroker.Close(ctx)
		_ = listenerNode.Shutdown(ctx)
	})

	_, err = node.Publish("iso:x", []byte(`{"n":1}`), centrifuge.WithHistory(10, time.Minute))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return handler.publications.Load() == 1
	}, 5*time.Second, 20*time.Millisecond)
	require.Never(t, func() bool {
		return handler.publications.Load() != 1
	}, 300*time.Millisecond, 20*time.Millisecond)

	// The keys are checked before any History call: reading history of a channel can create its meta key.
	redisClient, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	require.NoError(t, err)
	t.Cleanup(redisClient.Close)
	isoKeys, err := redisClient.Do(ctx, redisClient.B().Keys().Pattern(isoPrefix+"*").Build()).AsStrSlice()
	require.NoError(t, err)
	require.NotEmpty(t, isoKeys)
	defaultKeys, err := redisClient.Do(ctx, redisClient.B().Keys().Pattern(defaultPrefix+"*").Build()).AsStrSlice()
	require.NoError(t, err)
	require.Empty(t, defaultKeys)

	// History is kept by the iso broker and not by the default one.
	historyOptions := centrifuge.HistoryOptions{Filter: centrifuge.HistoryFilter{Limit: -1}}
	isoPubs, _, err := engines.brokers["iso"].History(ctx, "iso:x", historyOptions)
	require.NoError(t, err)
	require.Len(t, isoPubs, 1)
	defaultPubs, _, err := defaultBroker.History(ctx, "iso:x", historyOptions)
	require.NoError(t, err)
	require.Empty(t, defaultPubs)

	t.Logf("goroutines before %d, with engines running %d", goroutinesBefore, goroutinesRunning)
}

// joinRecordingHandler records the join messages which a presence manager delivers.
type joinRecordingHandler struct {
	joins chan *centrifuge.ClientInfo
}

var _ centrifuge.PresenceEventHandler = (*joinRecordingHandler)(nil)

func (h *joinRecordingHandler) HandleJoin(_ string, info *centrifuge.ClientInfo) error {
	select {
	case h.joins <- info:
	default:
	}
	return nil
}

func (h *joinRecordingHandler) HandleLeave(_ string, _ *centrifuge.ClientInfo) error {
	return nil
}

// newJoinTestNode creates a node for cfgContainer as the application does: the default engine is the memory one,
// and the named engines are created by the returned namespaceEngines. The node runs, and it is shut down at the end
// of the test.
func newJoinTestNode(t *testing.T, cfgContainer *config.Container) (*centrifuge.Node, *namespaceEngines) {
	t.Helper()
	engines := newNamespaceEngines(cfgContainer)
	nodeCfg := centrifuge.Config{Metrics: testNodeMetrics()}
	engines.nodeConfig(&nodeCfg)
	node, err := centrifuge.New(nodeCfg)
	require.NoError(t, err)
	defaultBroker, defaultPresenceManager, err := createMemoryEngine(node, orderedPresenceCheck(cfgContainer))
	require.NoError(t, err)
	node.SetBroker(defaultBroker)
	node.SetPresenceManager(defaultPresenceManager)
	require.NoError(t, engines.create(node, cfgContainer))
	require.NoError(t, node.Run())
	require.NoError(t, engines.run(node))
	t.Cleanup(func() {
		_ = node.Shutdown(context.Background())
		engines.close(context.Background())
	})
	return node, engines
}

// TestNamespaceEnginesJoinOverNamedBrokerPresenceIntegration checks that a namespace on a named Redis broker, with
// presence and join_leave and no presence_manager_name, uses the presence manager which follows the broker. A join
// published through the presence manager of node 1 reaches a subscriber of the channel on node 2, and the presence
// of the channel is visible on node 2.
func TestNamespaceEnginesJoinOverNamedBrokerPresenceIntegration(t *testing.T) {
	ctx := context.Background()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	isoPrefix := "t-" + suffix + "-join-iso"
	redisAddress := []string{"redis://127.0.0.1:6379"}

	cfg := config.DefaultConfig()
	var iso configtypes.NamedBroker
	iso.Name = "iso"
	iso.Enabled = true
	iso.Type = "redis"
	iso.Redis.Prefix = isoPrefix
	iso.Redis.Redis.Address = redisAddress
	cfg.Brokers = configtypes.NamedBrokers{iso}
	cfg.Channel.Namespaces = configtypes.ChannelNamespaces{
		{Name: "iso", ChannelOptions: configtypes.ChannelOptions{BrokerName: "iso", Presence: true, JoinLeave: true}},
	}
	cfgContainer, err := config.NewContainer(cfg)
	require.NoError(t, err)

	_, engines1 := newJoinTestNode(t, cfgContainer)
	node2, _ := newJoinTestNode(t, cfgContainer)

	// The subscriber of the channel is a presence manager on the prefix of the broker, as the broker test uses for
	// its subscriber: it receives the join messages which node 1 publishes.
	listenerNode, err := centrifuge.New(centrifuge.Config{Metrics: testNodeMetrics()})
	require.NoError(t, err)
	listenerShards, _, err := confighelpers.CentrifugeRedisShards(listenerNode, redisAddressConfig(redisAddress))
	require.NoError(t, err)
	listenerPresence, err := centrifuge.NewRedisPresenceManager(listenerNode, centrifuge.RedisPresenceManagerConfig{
		Shards: listenerShards,
		Prefix: isoPrefix,
	})
	require.NoError(t, err)
	joins := &joinRecordingHandler{joins: make(chan *centrifuge.ClientInfo, 10)}
	require.NoError(t, listenerPresence.RegisterEventHandler(joins))
	require.NoError(t, listenerPresence.Subscribe("iso:x"))
	t.Cleanup(func() {
		_ = listenerPresence.Close(ctx)
		_ = listenerNode.Shutdown(ctx)
	})

	info := &centrifuge.ClientInfo{ClientID: "client-" + suffix, UserID: "user-" + suffix}
	followingPresence := engines1.brokerPresence["iso"]
	require.NotNil(t, followingPresence)
	addResult, err := followingPresence.AddPresence(ctx, "iso:x", info, centrifuge.AddPresenceOptions{EmitJoin: true})
	require.NoError(t, err)
	require.True(t, addResult.Joined)

	select {
	case joined := <-joins.joins:
		require.Equal(t, info.ClientID, joined.ClientID)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "join of node 1 did not reach the subscriber")
	}

	result, err := node2.Presence("iso:x", centrifuge.PresenceOptions{})
	require.NoError(t, err)
	require.Len(t, result.Items, 1)
	require.Equal(t, info.ClientID, result.Items[0].Info.ClientID)
}

// redisAddressConfig returns the Redis configuration of the addresses, with the defaults of the config.
func redisAddressConfig(address []string) configtypes.Redis {
	redisCfg := config.DefaultConfig().Engine.Redis.Redis
	redisCfg.Address = address
	return redisCfg
}
