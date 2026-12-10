package api

import (
	"context"
	"testing"
	"time"

	. "github.com/centrifugal/centrifugo/v6/internal/apiproto"
	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/tools"

	"github.com/centrifugal/centrifuge"
	"github.com/stretchr/testify/require"
)

func TestValidateDisconnectDeferClient(t *testing.T) {
	tests := []struct {
		name    string
		request *DisconnectRequest
		want    *Error
	}{
		{
			name:    "absent defer client is allowed",
			request: &DisconnectRequest{User: "user-1"},
			want:    nil,
		},
		{
			name:    "empty defer client is the same as absent",
			request: &DisconnectRequest{User: "user-1", DeferClient: "", Client: "other", AllUsers: true},
			want:    nil,
		},
		{
			name:    "defer client alone is allowed",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1"},
			want:    nil,
		},
		{
			name:    "defer client with the same client filter is allowed",
			request: &DisconnectRequest{User: "user-1", Client: "c1", DeferClient: "c1"},
			want:    nil,
		},
		{
			name:    "defer client with a whitelist of other clients is allowed",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1", Whitelist: []string{"c2"}},
			want:    nil,
		},
		{
			name:    "defer client with a reconnectable code is allowed",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1", Disconnect: &Disconnect{Code: 4001, Reason: "r"}},
			want:    nil,
		},
		{
			name:    "defer client with a different client filter is refused",
			request: &DisconnectRequest{User: "user-1", Client: "c2", DeferClient: "c1"},
			want:    ErrorBadRequest,
		},
		{
			name:    "defer client whitelisted is refused",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1", Whitelist: []string{"c2", "c1"}},
			want:    ErrorBadRequest,
		},
		{
			name:    "defer client with code 3000 is refused",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1", Disconnect: &Disconnect{Code: 3000, Reason: "r"}},
			want:    ErrorBadRequest,
		},
		{
			name:    "defer client with code 3008 is refused",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1", Disconnect: &Disconnect{Code: 3008, Reason: "r"}},
			want:    ErrorBadRequest,
		},
		{
			name:    "defer client with all users is refused",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1", AllUsers: true},
			want:    ErrorBadRequest,
		},
		{
			name:    "defer client with a label filter is refused",
			request: &DisconnectRequest{User: "user-1", DeferClient: "c1", LabelFilter: &FilterNode{}},
			want:    ErrorBadRequest,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, validateDisconnectDeferClient(tt.request))
		})
	}
}

// TestDisconnectDeferClientRepliesBeforeClose disconnects the user through the Executor with defer_client naming a
// connection with an RPC in flight. The close waits for the call, so the reply is written before the close.
func TestDisconnectDeferClientRepliesBeforeClose(t *testing.T) {
	node := tools.NodeWithMemoryEngineNoHandlers()
	t.Cleanup(func() { _ = node.Shutdown(context.Background()) })
	node.OnConnecting(func(_ context.Context, _ centrifuge.ConnectEvent) (centrifuge.ConnectReply, error) {
		return centrifuge.ConnectReply{Credentials: &centrifuge.Credentials{UserID: "user-1"}}, nil
	})

	closes := make(chan centrifuge.Disconnect, 4)
	held := tools.HoldRPCs(node, func(_ *centrifuge.Client, disconnect centrifuge.Disconnect) {
		closes <- disconnect
	})
	t.Cleanup(held.ReleaseCalls)
	transport := tools.NewReplyCountingTransport()
	client, closeFn, err := tools.ConnectHeldClient(node, transport, held, "token")
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	cfgContainer, err := config.NewContainer(config.DefaultConfig())
	require.NoError(t, err)
	executor := NewExecutor(node, cfgContainer, &testSurveyCaller{}, ExecutorConfig{Protocol: "test"})
	resp := executor.Disconnect(context.Background(), &DisconnectRequest{
		User:        "user-1",
		DeferClient: client.ID(),
		Disconnect:  &Disconnect{Code: 4500, Reason: "logged out"},
	})
	require.Nil(t, resp.Error)
	require.Eventually(t, func() bool {
		return client.Closing()
	}, 5*time.Second, 5*time.Millisecond)
	closed, _ := transport.State()
	require.False(t, closed, "the connection closed while its RPC was in flight")

	held.ReleaseCalls()
	select {
	case disconnect := <-closes:
		require.Equal(t, centrifuge.Disconnect{Code: 4500, Reason: "logged out"}, disconnect)
	case <-time.After(5 * time.Second):
		t.Fatal("the connection did not close after its RPC replied")
	}
	require.Eventually(t, func() bool {
		closed, _ = transport.State()
		return closed
	}, 5*time.Second, 5*time.Millisecond)
	_, repliesAtClose := transport.State()
	require.Equal(t, 2, repliesAtClose, "the connect reply and the RPC reply must be written before the close")
}
