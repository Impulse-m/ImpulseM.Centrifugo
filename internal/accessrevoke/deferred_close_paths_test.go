package accessrevoke

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/tools"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// heldRPC holds the RPC calls of the test clients of a node. Each call sends on entered when it starts, then blocks until
// releaseCalls is called.
type heldRPC struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// releaseCalls lets the held calls finish. It is safe to call more than once.
func (h *heldRPC) releaseCalls() {
	h.once.Do(func() {
		close(h.release)
	})
}

// newHeldRPCNode returns a node whose clients hold every RPC call until releaseCalls is called. The held calls are released
// before the node shuts down. The node records the close of every client, as newCloseRecorder does.
func newHeldRPCNode(t *testing.T) (*centrifuge.Node, *closeRecorder, *heldRPC) {
	t.Helper()
	node := newRevokeTestNode(t)
	recorder := &closeRecorder{closes: make(map[string]centrifuge.Disconnect)}
	held := &heldRPC{
		entered: make(chan struct{}, 16),
		release: make(chan struct{}),
	}
	t.Cleanup(held.releaseCalls)
	node.OnConnect(func(client *centrifuge.Client) {
		client.OnRPC(func(_ centrifuge.RPCEvent, cb centrifuge.RPCCallback) {
			held.entered <- struct{}{}
			<-held.release
			cb(centrifuge.RPCReply{Data: []byte(`{}`)}, nil)
		})
		client.OnDisconnect(func(event centrifuge.DisconnectEvent) {
			recorder.mu.Lock()
			defer recorder.mu.Unlock()
			recorder.closes[client.ID()] = event.Disconnect
		})
	})
	return node, recorder, held
}

// connectHeldClient connects a client with token, then starts an RPC call which is held. It returns once the call has
// reached the handler, so the client has an RPC in flight.
func connectHeldClient(t *testing.T, node *centrifuge.Node, held *heldRPC, token string) *centrifuge.Client {
	t.Helper()
	client, closeFn, err := centrifuge.NewClient(context.Background(), node, tools.NewTestTransport())
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	connect, err := protocol.NewJSONCommandEncoder().Encode(&protocol.Command{
		Id:      1,
		Connect: &protocol.ConnectRequest{Token: token},
	})
	require.NoError(t, err)
	require.True(t, centrifuge.HandleReadFrame(client, bytes.NewReader(connect), 1<<20))

	rpc, err := protocol.NewJSONCommandEncoder().Encode(&protocol.Command{
		Id:  2,
		Rpc: &protocol.RPCRequest{Method: "held"},
	})
	require.NoError(t, err)
	go centrifuge.HandleReadFrame(client, bytes.NewReader(rpc), 1<<20)
	select {
	case <-held.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the RPC call did not reach the handler")
	}
	return client
}

// requireNoQueueState requires that the queue holds no queued connection and keeps no key for a retry.
func requireNoQueueState(t *testing.T, queue *DisconnectQueue) {
	t.Helper()
	require.Equal(t, 0, queuedCount(queue))
	queue.mu.Lock()
	defer queue.mu.Unlock()
	require.Empty(t, queue.retry)
	require.Empty(t, queue.held)
}

// TestRevokerSessionIndexDefersUserlessNamedClient revokes the session of a connection which has no user. The connection
// is found through the session index, and the named one is deferred, not queued.
func TestRevokerSessionIndexDefersUserlessNamedClient(t *testing.T) {
	node, recorder, held := newHeldRPCNode(t)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	client := connectHeldClient(t, node, held, "|"+testUUID+"|0|100")
	var tracked Tracked
	store.SessionConnections().Track(client, &tracked, mustKey(t, testUUID))

	require.NoError(t, revoker.revokeSession("", testUUID, 0, 0, &Disconnect{Code: 4001, Reason: "session revoked"}, client.ID()))
	require.True(t, client.Closing())
	requireNoQueueState(t, revoker.queue)
	_, closed := recorder.closeOf(client.ID())
	require.False(t, closed, "the named connection closed while its RPC was in flight")

	held.releaseCalls()
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, client.ID()))
}

// TestRevokerRetryLeavesDeferredClientAlone runs the retry passes while the deferral of a user-less named connection is
// pending: the session index retry, the user retry and retryConnection. None of them closes the connection, and none
// leaves a queue entry or a held key behind.
func TestRevokerRetryLeavesDeferredClientAlone(t *testing.T) {
	node, recorder, held := newHeldRPCNode(t)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)
	sessionKey := mustKey(t, testUUID)

	client := connectHeldClient(t, node, held, "|"+testUUID+"|0|100")
	var tracked Tracked
	store.SessionConnections().Track(client, &tracked, sessionKey)
	require.NoError(t, revoker.revokeSession("", testUUID, 0, 0, &Disconnect{Code: 4001, Reason: "session revoked"}, client.ID()))
	require.True(t, client.Closing())

	revoker.retry(retryKey{session: sessionKey})
	revoker.retryConnection(client, allAccessChecks, retryKey{session: sessionKey})
	requireNoQueueState(t, revoker.queue)
	_, closed := recorder.closeOf(client.ID())
	require.False(t, closed, "the session index retry closed the deferred connection")

	userClient := connectHeldClient(t, node, held, "user-1|"+testOtherUUID+"|0|100")
	require.NoError(t, revoker.revokeSession("user-1", testOtherUUID, 0, 0, &Disconnect{Code: 4001, Reason: "session revoked"}, userClient.ID()))
	require.True(t, userClient.Closing())
	revoker.retry(retryKey{user: "user-1"})
	revoker.retryConnection(userClient, allAccessChecks, retryKey{user: "user-1"})
	requireNoQueueState(t, revoker.queue)
	_, userClosed := recorder.closeOf(userClient.ID())
	require.False(t, userClosed, "the user retry closed the deferred connection")

	held.releaseCalls()
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, client.ID()))
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, userClient.ID()))
}

// TestSweepLeavesDeferredClientAlone revokes the session of a named connection with an RPC in flight, then runs the catch-up
// sweep. The sweep rejects the connection, but it is already closing, so nothing is queued and nothing is closed until the
// RPC replies.
func TestSweepLeavesDeferredClientAlone(t *testing.T) {
	node, recorder, held := newHeldRPCNode(t)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	client := connectHeldClient(t, node, held, "user-1|"+testUUID+"|0|100")
	require.NoError(t, revoker.revokeSession("user-1", testUUID, 0, 0, &Disconnect{Code: 4001, Reason: "session revoked"}, client.ID()))
	require.True(t, client.Closing())

	rejected, dropped := sweepConnections(node.Hub(), store, revoker.queue, allAccessChecks)
	require.Equal(t, 1, rejected)
	require.Equal(t, 0, dropped)
	requireNoQueueState(t, revoker.queue)
	_, closed := recorder.closeOf(client.ID())
	require.False(t, closed, "the sweep closed the deferred connection")

	held.releaseCalls()
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, client.ID()))
}

// TestInvalidateUserLeavesNamedClientThatPassesAlone invalidates the tokens below generation 5. The named connection holds
// generation 5, issued after the cut-off, so the invalidation does not match it: it is neither deferred nor closed, and the
// other connection, which does not pass, closes as today.
func TestInvalidateUserLeavesNamedClientThatPassesAlone(t *testing.T) {
	node, recorder, held := newHeldRPCNode(t)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	passing := connectHeldClient(t, node, held, "user-3|"+testOtherUUID+"|5|300")
	connectTestClient(t, node, "user-3|"+testUUID+"|4|100")
	waitConnections(t, node, "user-3", 2)

	require.NoError(t, revoker.invalidateUser("user-3", 5, 200, 0, 0, passing.ID()))
	waitConnections(t, node, "user-3", 1)

	require.False(t, passing.Closing(), "the named connection which passes the invalidation was deferred")
	_, closed := recorder.closeOf(passing.ID())
	require.False(t, closed, "the named connection which passes the invalidation was closed")
	requireNoQueueState(t, revoker.queue)
}
