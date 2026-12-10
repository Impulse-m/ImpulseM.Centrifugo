package tools

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/proxyproto"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

// TestTransport - test transport
type TestTransport struct {
	mu         sync.Mutex
	sink       chan []byte
	closed     bool
	closeCh    chan struct{}
	disconnect *centrifuge.Disconnect
	protoType  centrifuge.ProtocolType
}

// NewTestTransport - builder for TestTransport
func NewTestTransport() *TestTransport {
	return &TestTransport{
		protoType: centrifuge.ProtocolTypeJSON,
		closeCh:   make(chan struct{}),
	}
}

// Write - ...
func (t *TestTransport) Write(message []byte) error {
	return t.WriteMany(message)
}

// WriteMany - ...
func (t *TestTransport) WriteMany(messages ...[]byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return io.EOF
	}
	for _, buf := range messages {
		dataCopy := make([]byte, len(buf))
		copy(dataCopy, buf)
		if t.sink != nil {
			t.sink <- dataCopy
		}
	}
	return nil
}

// Name - ...
func (t *TestTransport) Name() string {
	return "test_transport"
}

func (t *TestTransport) AcceptProtocol() string {
	return "h1"
}

// Protocol - ...
func (t *TestTransport) Protocol() centrifuge.ProtocolType {
	return t.protoType
}

// ProtocolVersion returns transport protocol version.
func (t *TestTransport) ProtocolVersion() centrifuge.ProtocolVersion {
	return centrifuge.ProtocolVersion2
}

// Unidirectional - ...
func (t *TestTransport) Unidirectional() bool {
	return false
}

// DisabledPushFlags - ...
func (t *TestTransport) DisabledPushFlags() uint64 {
	return centrifuge.PushFlagDisconnect
}

// PingPongConfig ...
func (t *TestTransport) PingPongConfig() centrifuge.PingPongConfig {
	return centrifuge.PingPongConfig{}
}

// Emulation ...
func (t *TestTransport) Emulation() bool {
	return false
}

// Close - ...
func (t *TestTransport) Close(disconnect centrifuge.Disconnect) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.disconnect = &disconnect
	t.closed = true
	close(t.closeCh)
	return nil
}

// ReplyCountingTransport is a test transport which counts the replies written to the connection, and the replies written
// before the close. A reply is a frame of the connect or of an RPC; the close is the disconnect.
type ReplyCountingTransport struct {
	*TestTransport
	mu             sync.Mutex
	replies        int
	closed         bool
	repliesAtClose int
}

// NewReplyCountingTransport - builder for ReplyCountingTransport
func NewReplyCountingTransport() *ReplyCountingTransport {
	return &ReplyCountingTransport{TestTransport: NewTestTransport()}
}

// Write counts the replies which the message carries.
func (t *ReplyCountingTransport) Write(message []byte) error {
	return t.WriteMany(message)
}

// WriteMany counts the replies which the messages carry.
func (t *ReplyCountingTransport) WriteMany(messages ...[]byte) error {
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

// Close - records the replies written before the close, then closes the transport.
func (t *ReplyCountingTransport) Close(disconnect centrifuge.Disconnect) error {
	t.mu.Lock()
	t.closed = true
	t.repliesAtClose = t.replies
	t.mu.Unlock()
	return t.TestTransport.Close(disconnect)
}

// State returns whether the transport is closed and the number of replies written before its close.
func (t *ReplyCountingTransport) State() (bool, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed, t.repliesAtClose
}

// HeldRPC holds the RPC calls of the clients of a node. Each call sends on Entered when it starts, then blocks until
// ReleaseCalls is called.
type HeldRPC struct {
	Entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// ReleaseCalls lets the held calls finish. It is safe to call more than once.
func (h *HeldRPC) ReleaseCalls() {
	h.once.Do(func() {
		close(h.release)
	})
}

// HoldRPCs makes every client of node hold its RPC calls until ReleaseCalls is called. A test releases them before its
// node shuts down, for example with t.Cleanup(held.ReleaseCalls) registered after the node. onDisconnect, when not nil,
// is called with each client and the disconnect it closes with.
func HoldRPCs(node *centrifuge.Node, onDisconnect func(client *centrifuge.Client, disconnect centrifuge.Disconnect)) *HeldRPC {
	held := &HeldRPC{
		Entered: make(chan struct{}, 16),
		release: make(chan struct{}),
	}
	node.OnConnect(func(client *centrifuge.Client) {
		client.OnRPC(func(_ centrifuge.RPCEvent, cb centrifuge.RPCCallback) {
			held.Entered <- struct{}{}
			<-held.release
			cb(centrifuge.RPCReply{Data: []byte(`{}`)}, nil)
		})
		client.OnDisconnect(func(event centrifuge.DisconnectEvent) {
			if onDisconnect != nil {
				onDisconnect(client, event.Disconnect)
			}
		})
	})
	return held
}

// ConnectHeldClient connects a client of node with token over transport, then starts an RPC call which the held RPCs hold.
// It returns once the call has reached the handler, so the client has an RPC in flight, with the func which closes it. On
// error the client is closed already.
func ConnectHeldClient(
	node *centrifuge.Node,
	transport centrifuge.Transport,
	held *HeldRPC,
	token string,
) (*centrifuge.Client, centrifuge.ClientCloseFunc, error) {
	client, closeFn, err := centrifuge.NewClient(context.Background(), node, transport)
	if err != nil {
		return nil, nil, err
	}
	connect, err := protocol.NewJSONCommandEncoder().Encode(&protocol.Command{
		Id:      1,
		Connect: &protocol.ConnectRequest{Token: token},
	})
	if err != nil {
		_ = closeFn()
		return nil, nil, err
	}
	if !centrifuge.HandleReadFrame(client, bytes.NewReader(connect), 1<<20) {
		_ = closeFn()
		return nil, nil, errors.New("the connect command was not handled")
	}
	rpc, err := protocol.NewJSONCommandEncoder().Encode(&protocol.Command{
		Id:  2,
		Rpc: &protocol.RPCRequest{Method: "held"},
	})
	if err != nil {
		_ = closeFn()
		return nil, nil, err
	}
	go centrifuge.HandleReadFrame(client, bytes.NewReader(rpc), 1<<20)
	select {
	case <-held.Entered:
	case <-time.After(5 * time.Second):
		_ = closeFn()
		return nil, nil, errors.New("the RPC call did not reach the handler")
	}
	return client, closeFn, nil
}

// NodeWithMemoryEngineNoHandlers - builder for centrifuge node with memory engine
func NodeWithMemoryEngineNoHandlers() *centrifuge.Node {
	n, err := centrifuge.New(centrifuge.Config{})
	if err != nil {
		panic(err)
	}
	err = n.Run()
	if err != nil {
		panic(err)
	}
	return n
}

// NodeWithMemoryEngine - builder for centrifuge node with memory engine
func NodeWithMemoryEngine() *centrifuge.Node {
	n := NodeWithMemoryEngineNoHandlers()
	n.OnConnect(func(client *centrifuge.Client) {
		client.OnSubscribe(func(_ centrifuge.SubscribeEvent, cb centrifuge.SubscribeCallback) {
			cb(centrifuge.SubscribeReply{}, nil)
		})
		client.OnPublish(func(_ centrifuge.PublishEvent, cb centrifuge.PublishCallback) {
			cb(centrifuge.PublishReply{}, nil)
		})
	})
	return n
}

type CommonHTTPProxyTestCase struct {
	Node            *centrifuge.Node
	Client          *centrifuge.Client
	ClientCloseFunc centrifuge.ClientCloseFunc
	Server          *httptest.Server
	Mux             *http.ServeMux
}

func NewCommonHTTPProxyTestCase(ctx context.Context) *CommonHTTPProxyTestCase {
	node := NodeWithMemoryEngineNoHandlers()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)

	client, closeFn, err := centrifuge.NewClient(ctx, node, NewTestTransport())
	if err != nil {
		log.Fatalf("could not create centrifuge client: %v", err)
	}

	return &CommonHTTPProxyTestCase{
		Node:            node,
		Client:          client,
		ClientCloseFunc: closeFn,
		Server:          server,
		Mux:             mux,
	}
}

func (c *CommonHTTPProxyTestCase) Teardown() {
	defer func() { _ = c.Node.Shutdown(context.Background()) }()
	defer func() { _ = c.ClientCloseFunc() }()
	c.Server.Close()
}

type CommonGRPCProxyTestCase struct {
	Node            *centrifuge.Node
	Client          *centrifuge.Client
	ClientCloseFunc centrifuge.ClientCloseFunc
	Server          *grpc.Server
	Listener        *bufconn.Listener
}

func NewCommonGRPCProxyTestCase(ctx context.Context, srv proxyproto.CentrifugoProxyServer) *CommonGRPCProxyTestCase {
	node := NodeWithMemoryEngineNoHandlers()

	client, closeFn, err := centrifuge.NewClient(ctx, node, NewTestTransport())
	if err != nil {
		log.Fatalf("could not create centrifuge client: %v", err)
	}

	listener := bufconn.Listen(1024)
	server := grpc.NewServer()
	proxyproto.RegisterCentrifugoProxyServer(server, srv)

	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Fatalf("GRPC server exited with error: %v", err)
		}
	}()

	return &CommonGRPCProxyTestCase{
		Node:            node,
		Client:          client,
		ClientCloseFunc: closeFn,
		Server:          server,
		Listener:        listener,
	}
}

func (c *CommonGRPCProxyTestCase) Teardown() {
	defer func() { _ = c.Node.Shutdown(context.Background()) }()
	defer func() { _ = c.ClientCloseFunc() }()
	c.Server.Stop()
}

type TestClientMock struct {
	IDFunc           func() string
	UserIDFunc       func() string
	IsSubscribedFunc func(string) bool
	ContextFunc      func() context.Context
	TransportFunc    func() centrifuge.TransportInfo
	IdentityFunc     func() centrifuge.TokenIdentity
	storageMu        sync.Mutex
	storage          map[string]any
}

func (m *TestClientMock) Send(bytes []byte) error {
	//TODO implement me
	panic("implement me")
}

func (m *TestClientMock) Disconnect(disconnect ...centrifuge.Disconnect) {
	//TODO implement me
	panic("implement me")
}

func (m *TestClientMock) WritePublication(channel string, publication *centrifuge.Publication, sp centrifuge.StreamPosition) error {
	//TODO implement me
	panic("implement me")
}

func (m *TestClientMock) ID() string {
	if m.IDFunc != nil {
		return m.IDFunc()
	}
	panic("not implemented")
}

func (m *TestClientMock) UserID() string {
	if m.UserIDFunc != nil {
		return m.UserIDFunc()
	}
	panic("not implemented")
}

func (m *TestClientMock) IsSubscribed(s string) bool {
	if m.IsSubscribedFunc != nil {
		return m.IsSubscribedFunc(s)
	}
	panic("not implemented")
}

func (m *TestClientMock) Context() context.Context {
	if m.ContextFunc != nil {
		return m.ContextFunc()
	}
	panic("not implemented")
}

func (m *TestClientMock) Transport() centrifuge.TransportInfo {
	if m.TransportFunc != nil {
		return m.TransportFunc()
	}
	panic("not implemented")
}

func (m *TestClientMock) TokenIdentity() centrifuge.TokenIdentity {
	if m.IdentityFunc != nil {
		return m.IdentityFunc()
	}
	panic("not implemented")
}

func (m *TestClientMock) AcquireStorage() (map[string]any, func(map[string]any)) {
	m.storageMu.Lock()
	if m.storage == nil {
		m.storage = map[string]any{}
	}
	return m.storage, func(updatedStorage map[string]any) {
		m.storage = updatedStorage
		m.storageMu.Unlock()
	}
}

func (m *TestClientMock) Unsubscribe(ch string, unsubscribe ...centrifuge.Unsubscribe) {
	//TODO implement me
	panic("implement me")
}
