# Deferred close of one connection

Tracking issue: [#36](https://github.com/Impulse-m/ImpulseM.Centrifugo/issues/36). A revocation or a disconnect can name the connection that made a call. That connection closes after its RPC calls in flight have replied, so the client gets the reply before the disconnect.

## Why

A client calls an RPC whose handler ends the client's own session, for example log out or delete account. The backend revokes the session or disconnects the user on a separate path, often through an async consumer. When the revocation reaches the node before the RPC reply, the connection closes first. The client then sees a failed call for an action that succeeded. One deployment measured this on about 10% of such calls.

Every RPC proxy request carries the `client` of the calling connection. With this feature the backend passes that ID as `defer_client`. Only the named connection waits for its replies. Every other matching connection closes as it does today.

Nothing changes for a command without `defer_client`.

## API

`defer_client` is an optional string field, the connection ID. It is accepted by:

* `revoke_token`;
* `invalidate_user_tokens`;
* `disconnect`.

The JSON name is the same in the HTTP API, the gRPC API and every async consumer. An empty `defer_client` is the same as an absent one.

The command applies as it does without the field: the revocation is stored, and every matching connection closes. The named connection is the only exception. It closes after its RPC calls in flight. If no matching connection has that ID, the field changes nothing.

`defer_client` works with `user`, `session` and `client`.

### Validation of `disconnect`

`disconnect` with `defer_client` is a bad request when it also has any of these:

* a `client` which is not empty and differs from `defer_client`, because the filter can never match the named connection;
* a `whitelist` which names the same client, because a whitelisted connection is never matched;
* disconnect code 3000 or 3008, because the close skips the flush of the write queue and the reply would be lost;
* `all_users` or `label_filter`, because the executor does not pass these two options to the node.

## Backend contract

* Pass the `client` of the RPC proxy request as `defer_client` on every command that matches the calling connection.
* A matching command without the field closes the connection through the normal path. That close may happen before the reply.
* With one `revoke_token` per session, only the command for the caller's session needs the field.
* A command which the dedicated access revoke Kafka source skips on the owning node (disabled, stale or invalid) closes nothing there, as before.
* Use a disconnect code in 4000-4999. The terminal codes, which tell the client not to reconnect, are 3500-3999 and 4500-4999.

## Bounds

The named connection closes when its RPC calls in flight have ended. The wait is bounded by:

* `proxy.timeout` for HTTP and gRPC RPC proxies. The default is `1s`.
* The timeout of each registry method.
* The wait for a duplicate call that joins an earlier one, which uses the method timeout.

When `client.concurrency` is above 1, an admitted RPC may first wait for a free slot. The bound then grows by about one timeout per round of slots. No new RPC is admitted once the deferral starts.

In-process RPC extensions have no timeout. An extension must return promptly.

The deferral ends early if the token or a subscription of the connection expires during it. Core then closes the connection at once, and the reply in flight is lost. The chance is about the RPC duration divided by the token lifetime.

Publications on the connection's subscriptions are still delivered during the deferral.

In the default sequential mode the reader is busy with the RPC and reads no pong until it returns. This is the existing behaviour. Keep `proxy.timeout` below the pong timeout.

## Refusals during the deferral

While the deferral is pending, the server refuses new commands of the connection with error 399, `connection closing`, which is temporary:

* an RPC gets the error, so the app knows that the call did not run;
* a subscribe gets the error, and the JS, Java, Swift and C# SDKs retry it after the reconnect;
* a `send` gets the error with id 0, as any `send` error does.

A pong is still handled.

## What is not deferred

These close at once, as before:

* a `disconnect` without `defer_client`, and a direct `disconnect` call on a node;
* node shutdown;
* a transport which closes;
* token or subscription expiry, and the refresh of an expired token;
* an RPC which itself returns a disconnect error.

A revocation without `defer_client` which reaches a deferred connection does not close it early. Its disconnect is merged into the deferral, and the connection closes when its RPC calls end.

## Rolling upgrade

Upgrade every node before a backend sends `defer_client`.

* A node without this change ignores `defer_client` in a revocation notification, and closes the named connection at once.
* A node without this change ignores field 1000 of the disconnect control message, and closes the named connection at once.

In both cases the client gets today's behaviour, and no connection is left open. The deferral works once every node is upgraded.

## Cost

* Per RPC: the count of RPCs in flight lives in 4 bytes of padding of the connection struct, so the RPC path costs no memory and no allocation.
* Per deferred connection: the pending disconnect is stored in the connection's extension state, which is allocated if the connection has none yet.
* The close runs in its own goroutine, as every Disconnect does.
* No timer, sweep or broadcast is added.

## Example: log out

The client calls the `logout` RPC. The backend ends the session of the token that made the call. The request names the calling connection, so its reply comes first.

The proxy request carries `"client": "<client ID>"`. The backend passes it as `defer_client`:

```json
{
  "uid": "<session ID of the token>",
  "user": "user-1",
  "expire_at": 1798761600,
  "defer_client": "<client ID>",
  "disconnect": {"code": 4500, "reason": "logged out"}
}
```

Send this body to `revoke_token`. The connection with the ID `<client ID>` gets its reply, then the close with code 4500. Other connections of the session close as usual.

## Example: account deletion

The backend deletes the account, then disconnects every connection of the user. The connection that made the call is named, so it gets the reply first:

```json
{
  "user": "user-1",
  "defer_client": "<client ID>",
  "disconnect": {"code": 4500, "reason": "account deleted"}
}
```

Send this body to `disconnect`. The named connection closes after its RPC calls end. Every other connection of `user-1` closes at once.
