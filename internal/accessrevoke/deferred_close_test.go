package accessrevoke

import (
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/stretchr/testify/require"
)

// testDeferDisconnect is a reconnectable close, the kind a plain revocation uses.
var testDeferDisconnect = centrifuge.Disconnect{Code: 4001, Reason: "session revoked"}

func TestDeferNamedClientDefersOnlyTheNamedConnection(t *testing.T) {
	named := &fakeConnection{id: "named", inflight: 1}
	other := &fakeConnection{id: "other"}

	require.False(t, deferNamedClient(other, "named", testDeferDisconnect))
	require.False(t, other.Closing())

	require.True(t, deferNamedClient(named, "named", testDeferDisconnect))
	require.True(t, named.Closing())
	disconnects, _ := named.snapshot()
	require.Empty(t, disconnects)

	named.rpcFinished()
	disconnects, _ = named.snapshot()
	require.Equal(t, []centrifuge.Disconnect{testDeferDisconnect}, disconnects)
}

func TestDeferNamedClientEmptyNameDefersNothing(t *testing.T) {
	conn := &fakeConnection{id: ""}

	require.False(t, deferNamedClient(conn, "", testDeferDisconnect))
	require.False(t, conn.Closing())
}

func TestDeferWithoutRPCClosesAtOnce(t *testing.T) {
	conn := &fakeConnection{id: "conn"}

	conn.DeferDisconnect(testDeferDisconnect)
	require.True(t, conn.Closing())
	disconnects, _ := conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{testDeferDisconnect}, disconnects)
}

func TestDeferredCloseStartsOnceAfterLastRPC(t *testing.T) {
	conn := &fakeConnection{id: "conn", inflight: 2}

	conn.DeferDisconnect(testDeferDisconnect)
	conn.DeferDisconnect(testDeferDisconnect)
	conn.rpcFinished()
	disconnects, _ := conn.snapshot()
	require.Empty(t, disconnects)

	conn.rpcFinished()
	disconnects, _ = conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{testDeferDisconnect}, disconnects)
}

func TestDeferredConnectionRefusesBeginDisconnect(t *testing.T) {
	conn := &fakeConnection{id: "conn", inflight: 1}

	conn.DeferDisconnect(testDeferDisconnect)
	require.False(t, conn.BeginDisconnect(DisconnectUserBlocked))
	disconnects, _ := conn.snapshot()
	require.Empty(t, disconnects)

	conn.rpcFinished()
	disconnects, _ = conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{testDeferDisconnect}, disconnects)
}

func TestDeferredConnectionKeepsFirstDisconnectUnlessTerminal(t *testing.T) {
	first := centrifuge.Disconnect{Code: 4001, Reason: "first"}
	second := centrifuge.Disconnect{Code: 4002, Reason: "second"}
	conn := &fakeConnection{id: "conn", inflight: 1}

	conn.DeferDisconnect(first)
	conn.DeferDisconnect(second)
	conn.rpcFinished()
	disconnects, _ := conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{first}, disconnects)
}

func TestDeferredConnectionUpgradesToTerminalDisconnect(t *testing.T) {
	conn := &fakeConnection{id: "conn", inflight: 1}

	conn.DeferDisconnect(testDeferDisconnect)
	conn.DeferDisconnect(DisconnectUserBlocked)
	conn.rpcFinished()
	disconnects, _ := conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{DisconnectUserBlocked}, disconnects)
}

func TestQueueDoesNotQueueDeferredConnection(t *testing.T) {
	queue := NewDisconnectQueue(1000, 10)
	conn := &fakeConnection{id: "conn", inflight: 1}
	conn.DeferDisconnect(testDeferDisconnect)

	// A block_user during the deferral must not close the connection early, and its terminal code is kept.
	require.True(t, queue.enqueueKeyed(testRetryKey, conn, DisconnectUserBlocked, ReasonBlocked))
	require.Equal(t, 0, queuedCount(queue))
	require.Empty(t, queue.retry)
	require.Empty(t, queue.held)
	disconnects, _ := conn.snapshot()
	require.Empty(t, disconnects)

	conn.rpcFinished()
	disconnects, _ = conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{DisconnectUserBlocked}, disconnects)
}

func TestQueueRetryPassLeavesDeferredConnectionAlone(t *testing.T) {
	queue := NewDisconnectQueue(1000, 10)
	conn := &fakeConnection{id: "conn", inflight: 1}
	conn.DeferDisconnect(testDeferDisconnect)

	queue.requeueRetry(testRetryKey, conn, DisconnectUserBlocked, ReasonBlocked)
	require.Equal(t, 0, queuedCount(queue))
	require.Empty(t, queue.retry)
	require.Empty(t, queue.held)
	disconnects, _ := conn.snapshot()
	require.Empty(t, disconnects)

	conn.rpcFinished()
	disconnects, _ = conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{DisconnectUserBlocked}, disconnects)
}

func TestQueueBeginMergesQueuedTerminalIntoDeferral(t *testing.T) {
	queue := NewDisconnectQueue(1000, 10)
	conn := &fakeConnection{id: "conn", inflight: 1}

	// The terminal disconnect is queued before the deferral, then the queue begins the connection.
	require.True(t, queue.enqueueKeyed(testRetryKey, conn, DisconnectUserBlocked, ReasonBlocked))
	conn.DeferDisconnect(testDeferDisconnect)
	queue.begin(conn)
	disconnects, _ := conn.snapshot()
	require.Empty(t, disconnects)

	conn.rpcFinished()
	disconnects, _ = conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{DisconnectUserBlocked}, disconnects)
}

func TestQueueBeginAfterDeferralKeepsReplyBeforeClose(t *testing.T) {
	queue := NewDisconnectQueue(1000, 10)
	conn := &fakeConnection{id: "conn", inflight: 1}

	// The deferral reaches the word first, so the queue's begin must not close the connection while the RPC runs.
	require.True(t, queue.enqueueKeyed(testRetryKey, conn, testDeferDisconnect, ReasonSession))
	conn.DeferDisconnect(testDeferDisconnect)
	queue.begin(conn)
	disconnects, _ := conn.snapshot()
	require.Empty(t, disconnects)

	conn.rpcFinished()
	disconnects, _ = conn.snapshot()
	require.Equal(t, []centrifuge.Disconnect{testDeferDisconnect}, disconnects)
}

func TestRevokerRevokeSessionDefersOnlyNamedClient(t *testing.T) {
	node, recorder, held := newHeldRPCNode(t)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	named := connectHeldClient(t, node, held, "user-1|"+testUUID+"|0|100")
	other := connectTestClient(t, node, "user-1|"+testUUID+"|0|100")
	waitConnections(t, node, "user-1", 2)
	matching := clientsOf(t, node, "user-1", testUUID)
	require.Len(t, matching, 2)

	disconnect := &Disconnect{Code: 4001, Reason: "session revoked"}
	require.NoError(t, revoker.revokeSession("user-1", testUUID, 0, 0, disconnect, named.ID()))
	require.True(t, named.Closing())
	_, closed := recorder.closeOf(named.ID())
	require.False(t, closed, "the named connection closed while its RPC was in flight")

	held.ReleaseCalls()
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, named.ID()))
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, other.ID()))
}

func TestRevokerRevokeSessionUnknownDeferClientChangesNothing(t *testing.T) {
	node := newRevokeTestNode(t)
	recorder := newCloseRecorder(node)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	connectTestClient(t, node, "user-1|"+testUUID+"|0|100")
	waitConnections(t, node, "user-1", 1)
	matching := clientsOf(t, node, "user-1", testUUID)
	require.Len(t, matching, 1)

	disconnect := &Disconnect{Code: 4001, Reason: "session revoked"}
	require.NoError(t, revoker.revokeSession("user-1", testUUID, 0, 0, disconnect, "no-such-client"))
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, matching[0].ID()))
}

func TestRevokerInvalidateUserDefersNamedClient(t *testing.T) {
	node, recorder, held := newHeldRPCNode(t)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	named := connectHeldClient(t, node, held, "user-1|"+testUUID+"|0|100")
	other := connectTestClient(t, node, "user-1|"+testOtherUUID+"|0|100")
	waitConnections(t, node, "user-1", 2)

	require.NoError(t, revoker.invalidateUser("user-1", 5, 0, 0, 0, named.ID()))
	require.True(t, named.Closing())
	_, closed := recorder.closeOf(named.ID())
	require.False(t, closed, "the named connection closed while its RPC was in flight")

	held.ReleaseCalls()
	require.Equal(t, centrifuge.DisconnectExpired, recorder.waitClose(t, named.ID()))
	require.Equal(t, centrifuge.DisconnectExpired, recorder.waitClose(t, other.ID()))
}

func TestApplyKeepsDeferClient(t *testing.T) {
	node, recorder, held := newHeldRPCNode(t)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	named := connectHeldClient(t, node, held, "user-1|"+testUUID+"|0|100")
	waitConnections(t, node, "user-1", 1)

	require.NoError(t, revoker.Apply(Notification{
		Kind:        KindRevokeToken,
		User:        "user-1",
		Session:     testUUID,
		Disconnect:  &Disconnect{Code: 4001, Reason: "session revoked"},
		DeferClient: named.ID(),
	}))
	require.True(t, named.Closing())
	_, closed := recorder.closeOf(named.ID())
	require.False(t, closed, "the named connection closed while its RPC was in flight")

	held.ReleaseCalls()
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, named.ID()))
}

func TestDecodeOperationRevokeTokenKeepsDeferClient(t *testing.T) {
	body := []byte(`{"uid":"` + testUUID + `","user":"user-1","defer_client":"client-1","disconnect":{"code":4001,"reason":"r"}}`)

	operation, err := decodeOperation(KindRevokeToken, body)
	require.NoError(t, err)
	require.Equal(t, "client-1", operation.DeferClient)
	require.Equal(t, &Disconnect{Code: 4001, Reason: "r"}, operation.Disconnect)
}

func TestDecodeOperationRevokeTokenKeepsDeferClientWithInvalidDisconnect(t *testing.T) {
	// The invalid disconnect is dropped by SanitizeRevokeTokenBody, and the defer client must survive that.
	body := []byte(`{"uid":"` + testUUID + `","user":"user-1","defer_client":"client-1","disconnect":{"code":100,"reason":"r"}}`)

	operation, err := decodeOperation(KindRevokeToken, body)
	require.NoError(t, err)
	require.Equal(t, "client-1", operation.DeferClient)
	require.Nil(t, operation.Disconnect)
}

func TestDecodeOperationInvalidateUserTokensKeepsDeferClient(t *testing.T) {
	body := []byte(`{"user":"user-1","generation":5,"defer_client":"client-1"}`)

	operation, err := decodeOperation(KindInvalidateUserTokens, body)
	require.NoError(t, err)
	require.Equal(t, "client-1", operation.DeferClient)
}
