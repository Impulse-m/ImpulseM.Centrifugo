package accessrevoke

import (
	"github.com/centrifugal/centrifuge"
)

// deferNamedClient defers the close of connection when its ID is the defer client of a revocation, and reports whether
// it did. The close waits until the RPC calls of the connection in flight have replied, so the reply reaches the client
// before the disconnect. A deferred connection is not queued: the queue would close it at once. An empty deferClient
// names no connection, so nothing is deferred.
func deferNamedClient(connection Connection, deferClient string, disconnect centrifuge.Disconnect) bool {
	if deferClient == "" || connection.ID() != deferClient {
		return false
	}
	connection.DeferDisconnect(disconnect)
	return true
}
