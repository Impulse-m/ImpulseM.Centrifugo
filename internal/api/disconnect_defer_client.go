package api

import (
	"slices"

	. "github.com/centrifugal/centrifugo/v6/internal/apiproto"
)

// Codes of a disconnect whose close skips the flush of the write queue, so a reply queued before it would be lost.
const (
	disconnectCodeConnectionClosed uint32 = 3000
	disconnectCodeSlow             uint32 = 3008
)

// validateDisconnectDeferClient returns a bad request error when defer_client is combined with a disconnect which can
// never defer the named connection, and nil otherwise. An empty defer_client is the same as an absent one.
func validateDisconnectDeferClient(cmd *DisconnectRequest) *Error {
	if cmd.DeferClient == "" {
		return nil
	}
	// A different client filter can never match the named connection.
	if cmd.Client != "" && cmd.Client != cmd.DeferClient {
		return ErrorBadRequest
	}
	// A whitelisted connection is never matched, so naming it as deferred contradicts itself.
	if slices.Contains(cmd.Whitelist, cmd.DeferClient) {
		return ErrorBadRequest
	}
	if cmd.Disconnect != nil && (cmd.Disconnect.Code == disconnectCodeConnectionClosed || cmd.Disconnect.Code == disconnectCodeSlow) {
		return ErrorBadRequest
	}
	// The executor does not forward all_users and label_filter to the node, so the named connection would not be matched.
	if cmd.AllUsers || cmd.LabelFilter != nil {
		return ErrorBadRequest
	}
	return nil
}
