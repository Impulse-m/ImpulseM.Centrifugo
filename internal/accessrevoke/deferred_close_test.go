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
	node := newRevokeTestNode(t)
	recorder := newCloseRecorder(node)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	connectTestClient(t, node, "user-1|"+testUUID+"|0|100")
	connectTestClient(t, node, "user-1|"+testUUID+"|0|100")
	waitConnections(t, node, "user-1", 2)
	matching := clientsOf(t, node, "user-1", testUUID)
	require.Len(t, matching, 2)

	// Without a request in flight the named close starts at once, so both connections close with the same disconnect.
	// The ordering of the reply is pinned by the server tests with an RPC proxy.
	disconnect := &Disconnect{Code: 4001, Reason: "session revoked"}
	require.NoError(t, revoker.revokeSession("user-1", testUUID, 0, 0, disconnect, matching[0].ID()))
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, matching[0].ID()))
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, matching[1].ID()))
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
	node := newRevokeTestNode(t)
	recorder := newCloseRecorder(node)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	connectTestClient(t, node, "user-1|"+testUUID+"|0|100")
	connectTestClient(t, node, "user-1|"+testOtherUUID+"|0|100")
	waitConnections(t, node, "user-1", 2)
	clients := node.Hub().UserConnections("user-1")
	var named string
	for id := range clients {
		named = id
	}

	require.NoError(t, revoker.invalidateUser("user-1", 5, 0, 0, 0, named))
	require.Equal(t, centrifuge.DisconnectExpired, recorder.waitClose(t, named))
	for id := range clients {
		require.Equal(t, centrifuge.DisconnectExpired, recorder.waitClose(t, id))
	}
}

func TestApplyKeepsDeferClient(t *testing.T) {
	node := newRevokeTestNode(t)
	recorder := newCloseRecorder(node)
	store := NewStore(time.Minute)
	revoker := newTestRevoker(t, node, store)

	connectTestClient(t, node, "user-1|"+testUUID+"|0|100")
	waitConnections(t, node, "user-1", 1)
	matching := clientsOf(t, node, "user-1", testUUID)
	require.Len(t, matching, 1)

	require.NoError(t, revoker.Apply(Notification{
		Kind:        KindRevokeToken,
		User:        "user-1",
		Session:     testUUID,
		Disconnect:  &Disconnect{Code: 4001, Reason: "session revoked"},
		DeferClient: matching[0].ID(),
	}))
	require.Equal(t, testDeferDisconnect, recorder.waitClose(t, matching[0].ID()))
}

func TestResolveKeepsDeferClient(t *testing.T) {
	now := time.Unix(1000, 0)

	revoke, err := Resolve(Operation{Kind: KindRevokeToken, Session: testUUID, DeferClient: "client-1"}, now, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "client-1", revoke.DeferClient)

	invalidate, err := Resolve(Operation{Kind: KindInvalidateUserTokens, User: "user-1", DeferClient: "client-1"}, now, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "client-1", invalidate.DeferClient)
}

func TestNotificationDeferClientRoundTrip(t *testing.T) {
	notification := Notification{
		Kind:        KindRevokeToken,
		User:        "user-1",
		Session:     testUUID,
		ExpireAt:    2000,
		Disconnect:  &Disconnect{Code: 4001, Reason: "r"},
		DeferClient: "client-1",
	}
	data, err := EncodeNotification(notification)
	require.NoError(t, err)
	require.Contains(t, string(data), `"defer_client":"client-1"`)

	decoded, err := DecodeNotification(data)
	require.NoError(t, err)
	require.Equal(t, notification, decoded)
}

func TestNotificationWithoutDeferClientOmitsField(t *testing.T) {
	data, err := EncodeNotification(Notification{Kind: KindRevokeToken, Session: testUUID})
	require.NoError(t, err)
	require.NotContains(t, string(data), "defer_client")
}

func TestNotificationOldPayloadHasNoDeferClient(t *testing.T) {
	payload := []byte(`{"kind":"revoke_token","session":"` + testUUID + `","expire_at":2000,"disconnect":{"code":4001,"reason":"r"}}`)

	decoded, err := DecodeNotification(payload)
	require.NoError(t, err)
	require.Empty(t, decoded.DeferClient)
	require.Equal(t, Notification{
		Kind:       KindRevokeToken,
		Session:    testUUID,
		ExpireAt:   2000,
		Disconnect: &Disconnect{Code: 4001, Reason: "r"},
	}, decoded)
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

func TestSanitizeRevokeTokenBodyKeepsDeferClient(t *testing.T) {
	body := []byte(`{"uid":"` + testUUID + `","defer_client":"client-1","disconnect":{"code":100}}`)

	sanitized := SanitizeRevokeTokenBody(body)
	require.Contains(t, string(sanitized), `"defer_client":"client-1"`)
	require.NotContains(t, string(sanitized), "disconnect")
}
