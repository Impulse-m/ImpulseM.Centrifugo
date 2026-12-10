package client

import (
	"context"
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/accessrevoke"
	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
	"github.com/centrifugal/centrifugo/v6/internal/jwtverify"
	"github.com/centrifugal/centrifugo/v6/internal/proxy"
	"github.com/centrifugal/centrifugo/v6/internal/proxyproto"
	"github.com/centrifugal/centrifugo/v6/internal/tools"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// deferCloseMethod is the RPC method of the deferred close tests. Its namespace is proxied by deferCloseProxy.
const deferCloseMethod = "ns:thing"

// deferCloseProxy is an RPC proxy stub. Its call blocks until release is closed, and it fails once its timeout expires,
// as the HTTP and gRPC RPC proxies do with proxy.timeout. It sends on entered when a call starts.
type deferCloseProxy struct {
	timeout time.Duration
	entered chan struct{}
	release chan struct{}
}

// newDeferCloseProxy returns a stub whose calls last until release is closed or timeout expires.
func newDeferCloseProxy(timeout time.Duration) *deferCloseProxy {
	return &deferCloseProxy{
		timeout: timeout,
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
}

// ProxyRPC implements proxy.RPCProxy.
func (p *deferCloseProxy) ProxyRPC(ctx context.Context, _ *proxyproto.RPCRequest) (*proxyproto.RPCResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	p.entered <- struct{}{}
	select {
	case <-p.release:
		return &proxyproto.RPCResponse{
			Result: &proxyproto.RPCResult{Data: proxyproto.Raw([]byte(`"thing-reply"`))},
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Protocol implements proxy.RPCProxy.
func (p *deferCloseProxy) Protocol() string {
	return "deferclose"
}

// UseBase64 implements proxy.RPCProxy.
func (p *deferCloseProxy) UseBase64() bool {
	return false
}

// IncludeMeta implements proxy.RPCProxy.
func (p *deferCloseProxy) IncludeMeta() bool {
	return false
}

// newDeferCloseHandler returns a handler with a real Core node whose RPC namespace "ns" is proxied by rpcProxy.
func newDeferCloseHandler(t *testing.T, rpcProxy proxy.RPCProxy) (*Handler, *accessrevoke.Store, *centrifuge.Node) {
	t.Helper()
	return newDeferCloseHandlerOnNode(t, rpcProxy, tools.NodeWithMemoryEngineNoHandlers())
}

// newDeferCloseHandlerOnNode returns a handler on node, as newDeferCloseHandler does. The node is shut down when the
// test ends.
func newDeferCloseHandlerOnNode(
	t *testing.T,
	rpcProxy proxy.RPCProxy,
	node *centrifuge.Node,
) (*Handler, *accessrevoke.Store, *centrifuge.Node) {
	t.Helper()
	t.Cleanup(func() { _ = node.Shutdown(context.Background()) })

	cfg := config.DefaultConfig()
	cfg.Proxies = configtypes.NamedProxies{
		{Name: "backend", Proxy: configtypes.Proxy{Endpoint: "http://backend:9999", Timeout: configtypes.Duration(time.Second)}},
	}
	cfg.RPC.Namespaces = configtypes.RPCNamespaces{
		{Name: "ns", RpcOptions: configtypes.RpcOptions{ProxyEnabled: true, ProxyName: "backend"}},
	}
	cfgContainer, err := config.NewContainer(cfg)
	require.NoError(t, err)
	verifier, err := jwtverify.NewTokenVerifierJWT(jwtverify.VerifierConfig{
		HMACSecretKey: "secret",
	}, cfgContainer)
	require.NoError(t, err)
	store := accessrevoke.NewStore(time.Minute)
	proxies := &ProxyMap{RpcProxies: map[string]proxy.RPCProxy{"backend": rpcProxy}}
	h := NewHandler(node, cfgContainer, verifier, nil, proxies)
	h.SetAccessRevoke(store, nil)
	require.NoError(t, h.Setup())
	return h, store, node
}

// runDeferCloseQueue returns a disconnect queue which runs until the test ends, so the connections which are not
// deferred are closed the way the revoker closes them.
func runDeferCloseQueue(t *testing.T) *accessrevoke.DisconnectQueue {
	t.Helper()
	queue := accessrevoke.NewDisconnectQueue(1000, 10)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		_ = queue.Run(ctx)
	}()
	return queue
}

// connectDeferCloseClient connects a client with a token of user 42 and session revokeTestUUID. It returns the client
// and its transport, which records the replies.
func connectDeferCloseClient(t *testing.T, node *centrifuge.Node) (*centrifuge.Client, *recordingTransport) {
	t.Helper()
	token := getConnTokenWithClaims(t, map[string]any{
		"sub": "42",
		"jti": revokeTestUUID,
		"iat": time.Now().Unix(),
	})
	return connectDeferCloseWithToken(t, node, token)
}

// connectDeferCloseWithToken connects a client with token over a test transport, as connectDeferCloseClient does.
func connectDeferCloseWithToken(t *testing.T, node *centrifuge.Node, token string) (*centrifuge.Client, *recordingTransport) {
	t.Helper()
	transport := newRecordingTransport()
	client, closeFn, err := centrifuge.NewClient(context.Background(), node, transport)
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	sendRateLimitCommand(client, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token}})
	reply := transport.waitReply(t, 1)
	require.Nil(t, reply.Error)
	return client, transport
}

// sendDeferCloseRPC sends the RPC command of the tests from its own goroutine, as the reader goroutine of a transport
// does. With the default sequential handling the call runs inline, so sending it from the test goroutine would block the
// test until the call ends.
func sendDeferCloseRPC(client *centrifuge.Client) {
	go sendRateLimitCommand(client, &protocol.Command{Id: 2, Rpc: &protocol.RPCRequest{Method: deferCloseMethod}})
}

// requireDeferCloseEntered waits until a call reaches the proxy stub.
func requireDeferCloseEntered(t *testing.T, rpcProxy *deferCloseProxy) {
	t.Helper()
	select {
	case <-rpcProxy.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the RPC call did not reach the proxy")
	}
}

// applyDeferCloseRevoke revokes session revokeTestUUID of user 42 with the defer client, as a revoke_token from the
// backend does. The disconnect is the logged out close.
func applyDeferCloseRevoke(
	t *testing.T,
	node *centrifuge.Node,
	store *accessrevoke.Store,
	queue *accessrevoke.DisconnectQueue,
	deferClient string,
) {
	t.Helper()
	revoker := accessrevoke.NewRevoker(store, node.Hub(), queue)
	require.NoError(t, revoker.Apply(accessrevoke.Notification{
		Kind:        accessrevoke.KindRevokeToken,
		User:        "42",
		Session:     revokeTestUUID,
		Disconnect:  &accessrevoke.Disconnect{Code: 4500, Reason: "logged out"},
		DeferClient: deferClient,
	}))
}

// deferCloseLoggedOut is the close of the logged out tests.
var deferCloseLoggedOut = centrifuge.Disconnect{Code: 4500, Reason: "logged out"}

func TestDeferredCloseRepliesBeforeDisconnect(t *testing.T) {
	rpcProxy := newDeferCloseProxy(time.Minute)
	_, store, node := newDeferCloseHandler(t, rpcProxy)
	queue := runDeferCloseQueue(t)
	client, transport := connectDeferCloseClient(t, node)

	sendDeferCloseRPC(client)
	requireDeferCloseEntered(t, rpcProxy)

	applyDeferCloseRevoke(t, node, store, queue, client.ID())
	require.False(t, transport.disconnected(), "the connection closed while its RPC was in flight")

	close(rpcProxy.release)
	disconnect := transport.waitDisconnect(t)
	require.Equal(t, deferCloseLoggedOut, disconnect)
	// The connect reply and the RPC reply are both written before the close, which flushes the write queue.
	require.Equal(t, 2, transport.replyCount())
	reply := transport.waitReply(t, 2)
	require.Nil(t, reply.Error)
}

func TestDeferredCloseErrorReplyAfterProxyTimeout(t *testing.T) {
	const proxyTimeout = 300 * time.Millisecond
	rpcProxy := newDeferCloseProxy(proxyTimeout)
	_, store, node := newDeferCloseHandler(t, rpcProxy)
	queue := runDeferCloseQueue(t)
	client, transport := connectDeferCloseClient(t, node)

	started := time.Now()
	sendDeferCloseRPC(client)
	requireDeferCloseEntered(t, rpcProxy)

	// The stub never answers, so the error reply comes only when the proxy timeout expires.
	applyDeferCloseRevoke(t, node, store, queue, client.ID())
	reply := transport.waitReply(t, 2)
	require.NotNil(t, reply.Error)
	require.GreaterOrEqual(t, time.Since(started), proxyTimeout)

	disconnect := transport.waitDisconnect(t)
	require.Equal(t, deferCloseLoggedOut, disconnect)
	require.Equal(t, 2, transport.replyCount())
}

func TestDeferredCloseLeavesOtherConnectionsToTheQueue(t *testing.T) {
	rpcProxy := newDeferCloseProxy(time.Minute)
	_, store, node := newDeferCloseHandler(t, rpcProxy)
	queue := runDeferCloseQueue(t)
	named, namedTransport := connectDeferCloseClient(t, node)
	_, otherTransport := connectDeferCloseClient(t, node)

	sendDeferCloseRPC(named)
	requireDeferCloseEntered(t, rpcProxy)

	applyDeferCloseRevoke(t, node, store, queue, named.ID())

	// The other connection of the same session has no call in flight, so the queue closes it at once.
	require.Equal(t, deferCloseLoggedOut, otherTransport.waitDisconnect(t))
	require.False(t, namedTransport.disconnected(), "the named connection closed before its RPC replied")

	close(rpcProxy.release)
	require.Equal(t, deferCloseLoggedOut, namedTransport.waitDisconnect(t))
}

// TestDeferredCloseExpiryClosesAtOnce revokes the session of a connection whose token expires within two seconds, while its
// RPC call is in flight. The deferral does not hold back the expiry: the expiry closes the connection at once, and the
// reply of the call is lost, as it is without a deferral.
func TestDeferredCloseExpiryClosesAtOnce(t *testing.T) {
	rpcProxy := newDeferCloseProxy(time.Minute)
	// Without a refresh proxy the refresh is client-side, so the expiry close waits for the expired close delay, which
	// Core sets to 25 seconds when it is zero.
	expiryNode, err := centrifuge.New(centrifuge.Config{ClientExpiredCloseDelay: 100 * time.Millisecond})
	require.NoError(t, err)
	require.NoError(t, expiryNode.Run())
	_, store, node := newDeferCloseHandlerOnNode(t, rpcProxy, expiryNode)
	queue := runDeferCloseQueue(t)
	now := time.Now().Unix()
	token := getConnTokenWithClaims(t, map[string]any{
		"sub": "42",
		"jti": revokeTestUUID,
		"iat": now,
		"exp": now + 2,
	})
	client, transport := connectDeferCloseWithToken(t, node, token)

	sendDeferCloseRPC(client)
	requireDeferCloseEntered(t, rpcProxy)
	applyDeferCloseRevoke(t, node, store, queue, client.ID())

	// The expiry closes the connection with the call still in flight, so the logged out close does not wait for it.
	disconnect := transport.waitDisconnect(t)
	require.Equal(t, centrifuge.DisconnectExpired, disconnect)
	require.Equal(t, 1, transport.replyCount(), "only the connect reply is written before the expiry close")
	close(rpcProxy.release)
}
