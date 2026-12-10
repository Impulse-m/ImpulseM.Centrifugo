package api

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	. "github.com/centrifugal/centrifugo/v6/internal/apiproto"
	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/tools"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// replyTransport is a test transport which counts the replies written to the connection, and the replies written before
// the close. A reply is a frame of the connect or of an RPC; the close is the disconnect.
type replyTransport struct {
	*tools.TestTransport
	mu             sync.Mutex
	replies        int
	closed         bool
	repliesAtClose int
}

// Write implements the transport write.
func (t *replyTransport) Write(message []byte) error {
	return t.WriteMany(message)
}

// WriteMany implements the transport write of several messages, and counts the replies they carry.
func (t *replyTransport) WriteMany(messages ...[]byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, message := range messages {
		decoder := protocol.NewJSONReplyDecoder(message)
		for {
			_, err := decoder.Decode()
			if err != nil {
				break
			}
			t.replies++
		}
	}
	return nil
}

// Close implements the transport close, and records the replies written before it.
func (t *replyTransport) Close(disconnect centrifuge.Disconnect) error {
	t.mu.Lock()
	t.closed = true
	t.repliesAtClose = t.replies
	t.mu.Unlock()
	return t.TestTransport.Close(disconnect)
}

// state returns whether the connection is closed and the number of replies written before its close.
func (t *replyTransport) state() (bool, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed, t.repliesAtClose
}

// replyCount returns the number of replies written so far.
func (t *replyTransport) replyCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.replies
}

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

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCall := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseCall)
	closes := make(chan centrifuge.Disconnect, 4)
	node.OnConnect(func(client *centrifuge.Client) {
		client.OnRPC(func(_ centrifuge.RPCEvent, cb centrifuge.RPCCallback) {
			entered <- struct{}{}
			<-release
			cb(centrifuge.RPCReply{Data: []byte(`{}`)}, nil)
		})
		client.OnDisconnect(func(event centrifuge.DisconnectEvent) {
			closes <- event.Disconnect
		})
	})

	transport := &replyTransport{TestTransport: tools.NewTestTransport()}
	client, closeFn, err := centrifuge.NewClient(context.Background(), node, transport)
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	connect, err := protocol.NewJSONCommandEncoder().Encode(&protocol.Command{
		Id:      1,
		Connect: &protocol.ConnectRequest{Token: "token"},
	})
	require.NoError(t, err)
	require.True(t, centrifuge.HandleReadFrame(client, bytes.NewReader(connect), 1<<20))

	rpc, err := protocol.NewJSONCommandEncoder().Encode(&protocol.Command{
		Id:  2,
		Rpc: &protocol.RPCRequest{Method: "logout"},
	})
	require.NoError(t, err)
	go centrifuge.HandleReadFrame(client, bytes.NewReader(rpc), 1<<20)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the RPC call did not reach the handler")
	}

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
	closed, _ := transport.state()
	require.False(t, closed, "the connection closed while its RPC was in flight")

	releaseCall()
	select {
	case disconnect := <-closes:
		require.Equal(t, centrifuge.Disconnect{Code: 4500, Reason: "logged out"}, disconnect)
	case <-time.After(5 * time.Second):
		t.Fatal("the connection did not close after its RPC replied")
	}
	require.Eventually(t, func() bool {
		closed, _ = transport.state()
		return closed
	}, 5*time.Second, 5*time.Millisecond)
	_, repliesAtClose := transport.state()
	require.Equal(t, 2, repliesAtClose, "the connect reply and the RPC reply must be written before the close")
}
