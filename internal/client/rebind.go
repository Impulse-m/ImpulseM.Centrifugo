package client

import (
	"errors"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/accessrevoke"
	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/jwtverify"
	"github.com/centrifugal/centrifugo/v6/internal/proxy"
	"github.com/centrifugal/centrifugo/v6/internal/rpcregistry"
	"github.com/centrifugal/centrifugo/v6/internal/subsource"

	"github.com/centrifugal/centrifuge"
	"github.com/rs/zerolog/log"
)

// onRefreshToken answers a refresh which the refresh proxy does not answer. The token is checked the same way for a
// connection with and without a record. A connection without a record refreshes as upstream does. A token which keeps
// the identity of the connection refreshes it in place, and a token which changes it rebinds the connection.
func (h *Handler) onRefreshToken(c rebindableClient, e centrifuge.RefreshEvent) (centrifuge.RefreshReply, RefreshExtra, error) {
	cfg := h.cfgContainer.ConfigRef()
	token, err := h.tokenVerifier.VerifyConnectToken(e.Token, cfg.Client.InsecureSkipTokenSignatureVerify)
	if err != nil {
		return refreshVerifyError(c, err)
	}
	class, ok := rpcregistry.ConnectionAuthClass(token.AuthClass, token.UserID)
	if !ok {
		log.Info().Str("client", c.ID()).Str("user", c.UserID()).Msg("invalid refresh token auth class")
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectInvalidToken
	}
	if h.pendingLifetimeRefused(c.ID(), class, token) {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectInvalidToken
	}
	// An anonymous token is refused as it is on connect, whatever identity the connection holds.
	if token.UserID == "" && cfg.Client.DisallowAnonymousConnectionTokens {
		log.Info().Str("client", c.ID()).Msg("anonymous connection tokens disallowed")
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectPermissionDenied
	}
	rec := connStateOf(c)
	if rec == nil {
		return h.refreshWithoutRecord(c, token, class)
	}
	// A refresh which finds another one in progress is rejected, not queued, so a refresh never waits for another one.
	if !rec.refreshing.CompareAndSwap(false, true) {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorTooManyRequests
	}
	defer rec.refreshing.Store(false)
	if changesIdentity(rec, c, token.UserID, class) {
		return h.onRefreshRebind(c, rec, e.Token, token, class)
	}
	return h.refreshSameIdentity(c, rec, e.Token, token, class)
}

// onRefreshProxy answers a refresh which the refresh proxy answers. The refresh is not rejected for another one in
// progress: the expiry of a connection calls it too, and a rejection would close the connection. Each move of the identity
// of the record waits for the other ones of the connection, see moveProxyIdentity. A connection without a record has no
// identity to move.
func (h *Handler) onRefreshProxy(
	c rebindableClient,
	e centrifuge.RefreshEvent,
	refreshProxyHandler proxy.RefreshHandlerFunc,
) (centrifuge.RefreshReply, RefreshExtra, error) {
	if h.isUserBlocked(c.UserID(), "refresh") {
		return centrifuge.RefreshReply{}, RefreshExtra{}, accessrevoke.DisconnectUserBlocked
	}
	r, extra, err := refreshProxyHandler(c, e, getPerCallData(c))
	if err == nil && extra.Meta != nil {
		setStorageMeta(c, extra.Meta)
	}
	if err == nil && r.TokenIdentity != nil {
		h.moveProxyIdentity(c, connStateOf(c), *r.TokenIdentity)
	}
	return r, RefreshExtra{}, err
}

// moveProxyIdentity moves the identity of a connection to the token identity a refresh proxy returned. The user, the
// account, the origin, the class and the token of the record stay as they are: the proxy has no token of this server.
// The moves of one connection are ordered by moveMu, which is held across the load, the store and the sync of the
// session index, so the index ends on the session the record holds. The record holds the new identity, so the revoker
// and the recheck check the new session. The dedup scope follows it too, since each call computes its scope from the
// identity of the record.
func (h *Handler) moveProxyIdentity(c rebindableClient, rec *connState, identity centrifuge.TokenIdentity) {
	if rec == nil {
		return
	}
	rec.moveMu.Lock()
	defer rec.moveMu.Unlock()
	next := movedIdentity(rec.identity.Load(), identity)
	rec.identity.Store(next)
	runTestHook(&testHookProxyMoved, c)
	h.syncSessionConnection(c, rec, c.UserID(), next.identity)
}

// refreshWithoutRecord answers a refresh of a connection which has no record. Such a connection has no rebind: a token of
// its user refreshes it, and a token of another user disconnects it.
func (h *Handler) refreshWithoutRecord(
	c rebindableClient,
	token jwtverify.ConnectToken,
	class rpcregistry.AuthClass,
) (centrifuge.RefreshReply, RefreshExtra, error) {
	if token.UserID != c.UserID() {
		log.Info().Str("token_user", token.UserID).Str("user", c.UserID()).Str("client", c.ID()).Msg("refresh token user mismatch")
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectInvalidToken
	}
	identity := tokenIdentityOf(token)
	// The session is tracked before the check, as refreshSameIdentity does. A revocation applied after the check then finds
	// the connection in the index, and one applied before it is seen by the check, whose rejection closes the connection,
	// which releases the track.
	if h.accessStore != nil && c.UserID() == "" {
		h.trackRefreshedSession(c, identity.Session)
	}
	runTestHook(&testHookRefreshTracked, c)
	result := h.checkAccess(token.UserID, identity, accessrevoke.OptionsFromConfig(h.cfgContainer.ConfigRef()), "refresh")
	if result.Verdict != accessrevoke.Allowed {
		return refreshRevokeReply(c.ID(), c.UserID(), result)
	}
	if token.Meta != nil {
		setStorageMeta(c, token.Meta)
	}
	return h.refreshReply(token, identity, class, false), RefreshExtra{Subs: token.Subs, CheckSubs: true, FilterTemplateClaims: token.FilterTemplateClaims}, nil
}

// refreshReply returns the reply of a refresh which keeps or moves the identity of a connection. The user and the auth
// class are set only when setIdentity is set, see replyIdentityOn. A pending connection carries no info, as on connect,
// so the reply does not set one: Core would write it into the connection.
func (h *Handler) refreshReply(
	token jwtverify.ConnectToken,
	identity centrifuge.TokenIdentity,
	class rpcregistry.AuthClass,
	setIdentity bool,
) centrifuge.RefreshReply {
	reply := centrifuge.RefreshReply{
		ExpireAt:      token.ExpireAt,
		TokenIdentity: &identity,
	}
	if class != rpcregistry.AuthClassPending2FA {
		reply.Info = token.Info
	}
	if setIdentity {
		reply.User = token.UserID
		reply.AuthClass = h.authClassName(class)
	}
	return reply
}

// tokenExpiredAt reports whether Core refuses a rebind to exp at the time now: an expiration is negative, or it is not
// in the future. Zero disarms it.
func tokenExpiredAt(exp int64, now int64) bool {
	return exp < 0 || (exp > 0 && exp <= now)
}

// rebindExpired reports whether Core refuses a rebind to expireAt: an expiration is zero, which disarms it, or in the
// future. The clock is read only for an expiration above zero.
func rebindExpired(expireAt int64) bool {
	return expireAt < 0 || (expireAt > 0 && tokenExpiredAt(expireAt, time.Now().Unix()))
}

// refreshVerifyError maps the error of verifying a refresh token to the refresh reply and error.
func refreshVerifyError(c rebindableClient, err error) (centrifuge.RefreshReply, RefreshExtra, error) {
	if errors.Is(err, jwtverify.ErrTokenExpired) {
		return centrifuge.RefreshReply{Expired: true}, RefreshExtra{}, nil
	}
	if errors.Is(err, jwtverify.ErrInvalidToken) {
		log.Info().Err(err).Str("client", c.ID()).Str("user", c.UserID()).Msg("invalid refresh token")
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectInvalidToken
	}
	log.Error().Err(err).Str("client", c.ID()).Str("user", c.UserID()).Msg("error verifying refresh token")
	return centrifuge.RefreshReply{}, RefreshExtra{}, err
}

// changesIdentity reports whether a refresh with a token of tokenUser and class changes the identity of the connection:
// the user of the token, or the user Core sees. Core sees no user for a pending connection, so the token user is
// compared as well.
func changesIdentity(rec *connState, c Client, tokenUser string, class rpcregistry.AuthClass) bool {
	return rec.identity.Load().tokenUser != tokenUser || coreUserID(class, tokenUser) != c.UserID()
}

// onRefreshRebind answers a refresh whose token changes the identity of the connection. With rebind disabled the
// connection is disconnected, as before. Otherwise the connection moves to the identity of the token in place: its
// user, token, expiration and channels follow the transition between auth classes.
func (h *Handler) onRefreshRebind(
	c rebindableClient,
	rec *connState,
	token string,
	verified jwtverify.ConnectToken,
	nextClass rpcregistry.AuthClass,
) (centrifuge.RefreshReply, RefreshExtra, error) {
	cfg := h.cfgContainer.ConfigRef()
	if !cfg.Client.Rebind.Enabled {
		log.Info().Str("token_user", verified.UserID).Str("user", c.UserID()).Str("client", c.ID()).Msg("refresh token user mismatch")
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectInvalidToken
	}
	prev := rec.identity.Load()
	// A connection made through a connect proxy never changes its identity: the channels the proxy granted were granted
	// under the proxy's terms, and no token proves a transition from them.
	if prev.origin == originProxy {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorPermissionDenied
	}
	// A downgrade is refused while the handler runs with a concurrency above one: client.concurrency is read at start, so a
	// reload which allows a downgrade does not change the connections which run, and two commands could interleave with it.
	allowDowngrade := cfg.Client.Rebind.AllowDowngrade && h.runningConcurrency <= 1
	// A connection which holds a user is refused an anonymous token above one command at a time, whatever its class:
	// the channels of the user go in two passes, and a second command could commit between them. The user is the one
	// the connection holds, not the one Core sees, so a pending connection, which Core sees with no user, is covered too.
	if verified.UserID == "" && prev.tokenUser != "" && h.runningConcurrency > 1 {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectInvalidToken
	}
	// A logout of a connection with a user disconnects it unless allow_downgrade is set. The check comes before the
	// class check, so the logout of a connection is disconnected the same way whatever its class.
	if verified.UserID == "" && c.UserID() != "" && !allowDowngrade {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.DisconnectInvalidToken
	}
	claim := h.registryConfig().AuthClassClaim
	// A connection with a user whose class was derived under another claim is not proven by the claim configured now.
	// The user is read from the record: Core sees no user for a pending connection, which has one.
	if prev.tokenUser != "" && prev.claim != claim {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorPermissionDenied
	}
	// A connection keeps the account it has held, which is the user of its last token with a user, so a logout does not
	// free it to take another user. An anonymous token has no user, so it is only checked by the transition. A connection
	// with no account may take any user.
	if held := prev.account; held != "" && verified.UserID != "" && held != verified.UserID {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorPermissionDenied
	}
	if err := rebindTransitionError(effectiveClass(prev, claim, c.UserID()), nextClass, allowDowngrade); err != nil {
		return centrifuge.RefreshReply{}, RefreshExtra{}, err
	}

	// The current identity of the connection is still valid, so a rejected token is an error of the
	// refresh and the connection keeps its identity.
	identity := tokenIdentityOf(verified)
	result := h.checkAccess(verified.UserID, identity, accessrevoke.OptionsFromConfig(cfg), "refresh")
	if result.Verdict != accessrevoke.Allowed {
		return centrifuge.RefreshReply{}, RefreshExtra{}, revokeError(c.ID(), verified.UserID, result, centrifuge.ErrorTokenExpired)
	}
	// Core refuses a rebind to an expiration which is not in the future. The refusal is found here, before the channels
	// of the user go, so a token which is about to expire leaves the connection with its channels.
	if rebindExpired(verified.ExpireAt) {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorTokenExpired
	}

	newUser := coreUserID(nextClass, verified.UserID)
	// A rebind subscribes the personal channel and the channels of its token after the identity moves. Core closes a
	// connection whose subscribe finds client.channel_limit reached, so a rebind which would not fit is refused here,
	// while the connection keeps its identity and its channels. This holds for a rebind to no user too.
	if h.reboundChannelsExceedLimit(c, newUser, verified.Subs, cfg) {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorLimitExceeded
	}
	// The identity is signed before the rate limit and the templates are checked, so a signing error changes nothing.
	kept, registryIdentity, signErr := h.keptCredentials(token, verified, nextClass, claim)
	if signErr != nil {
		return centrifuge.RefreshReply{}, RefreshExtra{}, identityFailure(c.ID(), signErr)
	}
	oldUser := c.UserID()
	// An upgrade to a user takes the connect rate limit of that user, the bucket a connect of the user takes. A refused take
	// is an error of the refresh: nothing has changed yet, so the connection keeps its identity.
	if newUser != "" && newUser != oldUser && !h.userConnectAllowed(newUser) {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorTooManyRequests
	}
	// The templates of the subscriptions of the new identity are checked before anything moves, so a refusal leaves the
	// connection as it was.
	filters, templateErr := h.checkReboundFilters(c, verified, newUser)
	if templateErr != nil {
		return centrifuge.RefreshReply{}, RefreshExtra{}, templateErr
	}
	// The rate limit state of the new user is attached before the rebind, and detached again when it fails.
	// Attaching releases the state of the previous user, so only a connection without a user is detached.
	if newUser == "" {
		h.detachRateLimit(c)
	} else {
		h.attachRateLimit(c, newUser)
	}
	// The new identity is stored before the Core user changes, so a call which overlaps the rebind sees the new class and
	// token. A failed rebind stores the previous identity back.
	rec.identity.Store(nextIdentity(prev, originToken, nextClass, claim, kept, registryIdentity, verified))
	// The channels of the user go before the identity moves, so the anonymous identity never receives them. A rebind
	// which Core refuses after this leaves the connection without them: its personal channel comes back on the next refresh
	// with the same user, and the channels which the client subscribed itself do not, see the known gaps of the README.
	if newUser == "" {
		h.unsubscribeNotAnonymous(c)
	}
	// A pending connection is anonymous to Core and carries no info, as on connect, see setCoreCredentials.
	info := verified.Info
	if nextClass == rpcregistry.AuthClassPending2FA {
		info = nil
	}
	err := c.Rebind(centrifuge.RebindOptions{
		UserID:        newUser,
		ExpireAt:      verified.ExpireAt,
		TokenIdentity: identity,
		Info:          info,
	})
	if err != nil {
		rec.identity.Store(prev)
		h.detachRateLimit(c)
		// A connection closed meanwhile is released by its disconnect, so the old user is not attached again. A disconnect
		// which ran between the detach and the attach released nothing, so the attach is released when the connection is
		// closed by now: the disconnect sets closed before it detaches.
		if !errors.Is(err, centrifuge.ErrRebindClosed) {
			h.attachRateLimit(c, oldUser)
			if rec.track.Closed() {
				h.detachRateLimit(c)
			}
		}
		if revoked := h.recheckIdentity(c, rec, prev); revoked != nil {
			return centrifuge.RefreshReply{}, RefreshExtra{}, revoked
		}
		return centrifuge.RefreshReply{}, RefreshExtra{}, rebindError(c.ID(), err)
	}
	runTestHook(&testHookRebound, c)
	h.syncSessionConnection(c, rec, newUser, identity)
	// The values of the templates move with the user once the rebind is applied, see commitRebindFilters.
	if err := h.commitRebindFilters(c, filters); err != nil {
		return centrifuge.RefreshReply{}, RefreshExtra{}, err
	}
	// The channels which the require option dropped are unsubscribed, and their records go with them.
	dropRebindChannels(c, filters.dropped)
	// Channels which committed while the rebind ran are unsubscribed here, see unsubscribeNotAnonymous.
	if newUser == "" {
		h.unsubscribeNotAnonymous(c)
	}

	// A revocation applied between the check above and the rebind is caught here, as a connection is
	// checked after it is registered.
	result = h.checkAccess(verified.UserID, identity, accessrevoke.OptionsFromConfig(cfg), "rebind")
	if result.Verdict != accessrevoke.Allowed {
		return centrifuge.RefreshReply{}, RefreshExtra{}, revokeError(c.ID(), verified.UserID, result, centrifuge.DisconnectExpired)
	}

	if err := h.subscribeRebound(c, newUser, filters.subs); err != nil {
		return centrifuge.RefreshReply{}, RefreshExtra{}, err
	}
	if verified.Meta != nil {
		setStorageMeta(c, verified.Meta)
	}
	return h.refreshReply(verified, identity, nextClass, h.replyIdentityOn(cfg)), RefreshExtra{}, nil
}

// refreshSameIdentity answers a refresh whose token keeps the identity of the connection. The session is tracked before
// the check. A revocation applied after the check then finds the connection in the index, and one applied before it is
// seen by the check. The identity is stored before the check too, so a connection with a user, which is not in the
// index, is found by a revocation of the new session. A rejected refresh stores the previous identity back.
func (h *Handler) refreshSameIdentity(
	c rebindableClient,
	rec *connState,
	refreshToken string,
	verified jwtverify.ConnectToken,
	class rpcregistry.AuthClass,
) (centrifuge.RefreshReply, RefreshExtra, error) {
	cfg := h.cfgContainer.ConfigRef()
	prev := rec.identity.Load()
	// The class of a token changes only through the transition table, and a same-user change between authenticated and
	// bot is none of its transitions. A connection made through a connect proxy holds no class of its own, so only a token
	// which gives its user the class the user has is a renewal; the auth class claim does not apply to it. A token
	// connection keeps its class: a refresh whose token derives another class is refused, fail-closed, which includes a
	// claim changed since the connect.
	if prev.origin == originProxy {
		userClass, _ := rpcregistry.ConnectionAuthClass("", c.UserID())
		if class != userClass {
			return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorPermissionDenied
		}
	} else if prev.class != 0 && prev.class != class {
		return centrifuge.RefreshReply{}, RefreshExtra{}, centrifuge.ErrorPermissionDenied
	}
	identity := tokenIdentityOf(verified)
	claim := h.registryConfig().AuthClassClaim
	kept, registryIdentity, err := h.keptCredentials(refreshToken, verified, class, claim)
	if err != nil {
		return centrifuge.RefreshReply{}, RefreshExtra{}, identityFailure(c.ID(), err)
	}
	rec.identity.Store(nextIdentity(prev, originToken, class, claim, kept, registryIdentity, verified))
	h.syncSessionConnection(c, rec, c.UserID(), identity)
	runTestHook(&testHookRefreshTracked, c)
	result := h.checkAccess(verified.UserID, identity, accessrevoke.OptionsFromConfig(cfg), "refresh")
	if result.Verdict != accessrevoke.Allowed {
		rec.identity.Store(prev)
		if revoked := h.recheckIdentity(c, rec, prev); revoked != nil {
			return centrifuge.RefreshReply{}, RefreshExtra{}, revoked
		}
		return refreshRevokeReply(c.ID(), c.UserID(), result)
	}
	if err := h.restorePersonalChannel(c); err != nil {
		rec.identity.Store(prev)
		if revoked := h.recheckIdentity(c, rec, prev); revoked != nil {
			return centrifuge.RefreshReply{}, RefreshExtra{}, revoked
		}
		return centrifuge.RefreshReply{}, RefreshExtra{}, err
	}
	if verified.Meta != nil {
		setStorageMeta(c, verified.Meta)
	}
	reply := h.refreshReply(verified, identity, class, h.replyIdentityOn(cfg))
	return reply, RefreshExtra{Subs: verified.Subs, CheckSubs: true, FilterTemplateClaims: verified.FilterTemplateClaims}, nil
}

// rebindAllowed reports whether a connection of class from may move to class to. Downgrades of an
// authenticated connection are checked by rebindTransitionError.
func rebindAllowed(from rpcregistry.AuthClass, to rpcregistry.AuthClass) bool {
	switch from {
	case rpcregistry.AuthClassAnonymous:
		return to == rpcregistry.AuthClassPending2FA || to == rpcregistry.AuthClassAuthenticated || to == rpcregistry.AuthClassBot
	case rpcregistry.AuthClassPending2FA:
		return to == rpcregistry.AuthClassAuthenticated || to == rpcregistry.AuthClassAnonymous
	}
	return false
}

// rebindTransitionError returns the error of a refresh which moves a connection of class from to class to, or
// nil when the transition is allowed. A refresh of an authenticated connection to an anonymous token is a
// logout: it keeps the connection only with allowDowngrade, and disconnects it otherwise, as upstream does.
// Any other transition which is not allowed is a permission error, and the connection keeps its class.
func rebindTransitionError(from rpcregistry.AuthClass, to rpcregistry.AuthClass, allowDowngrade bool) error {
	isLogout := from == rpcregistry.AuthClassAuthenticated || from == rpcregistry.AuthClassBot
	if isLogout && to == rpcregistry.AuthClassAnonymous {
		if allowDowngrade {
			return nil
		}
		return centrifuge.DisconnectInvalidToken
	}
	if rebindAllowed(from, to) {
		return nil
	}
	return centrifuge.ErrorPermissionDenied
}

// rebindError maps an error of Client.Rebind to the error of the refresh. A new user over its connection limit is an
// error of the refresh, not a disconnect: the connection keeps its identity, and the client may refresh again later.
func rebindError(clientID string, err error) error {
	switch {
	case errors.Is(err, centrifuge.ErrRebindUserLimit):
		return centrifuge.ErrorTooManyRequests
	case errors.Is(err, centrifuge.ErrRebindExpired):
		return centrifuge.ErrorTokenExpired
	case errors.Is(err, centrifuge.ErrRebindClosed):
		return centrifuge.DisconnectConnectionClosed
	}
	log.Error().Err(err).Str("client", clientID).Msg("error rebinding connection")
	return centrifuge.DisconnectServerError
}

// recheckIdentity checks prev, the identity a connection holds again after a refresh which failed or was rejected once
// its new identity was stored. A revocation applied while the new identity was stored found the record holding that
// identity, so the session of prev is tracked again and checked here. It returns the disconnect of a connection whose
// prev is revoked, or nil when prev is allowed.
func (h *Handler) recheckIdentity(c rebindableClient, rec *connState, prev *connIdentity) error {
	h.syncSessionConnection(c, rec, c.UserID(), prev.identity)
	result := h.checkAccess(prev.tokenUser, prev.identity, accessrevoke.OptionsFromConfig(h.cfgContainer.ConfigRef()), "recheck")
	if result.Verdict == accessrevoke.Allowed {
		return nil
	}
	return revokeError(c.ID(), prev.tokenUser, result, centrifuge.DisconnectExpired)
}

// unsubscribeNotAnonymous unsubscribes the channels which a connection without a user may not keep: the
// channels of a user, the personal channel, and the channels of token and proxy sources. A client channel stays
// when its namespace allows anonymous subscriptions.
func (h *Handler) unsubscribeNotAnonymous(c rebindableClient) {
	for channel, chCtx := range c.ChannelsWithContext() {
		if h.keepsAnonymous(channel, chCtx.Source) {
			continue
		}
		c.Unsubscribe(channel, centrifuge.Unsubscribe{Code: centrifuge.UnsubscribeCodeServer, Reason: "server unsubscribed"})
	}
}

// keepsAnonymous reports whether a channel of source may stay on a connection without a user.
func (h *Handler) keepsAnonymous(channel string, source uint8) bool {
	if source != subsource.ClientAllowed && source != subsource.ClientInsecure {
		return false
	}
	_, _, chOpts, found, err := h.cfgContainer.ChannelOptions(channel)
	if err != nil || !found {
		return false
	}
	if h.cfgContainer.IsUserLimited(channel) && chOpts.UserLimitedChannels {
		return false
	}
	return chOpts.SubscribeForAnonymous
}

// subscribeRebound subscribes a rebound connection to the channels of its token. A connection with a user also gets
// its personal channel, and the single connection of the user is enforced first. The channels the connection has
// already are kept. The subscriptions are not checked against the token channels of the connection, so a refresh
// does not disconnect it. A personal channel which cannot be resolved disconnects the connection after the rebind,
// which leaves no half-moved connection: a disconnect ends the connection and releases what it holds. The templates
// of the subscriptions are applied to them, see reboundTemplateSubscriptions.
func (h *Handler) subscribeRebound(c rebindableClient, userID string, subs map[string]centrifuge.SubscribeOptions) error {
	cfg := h.cfgContainer.ConfigRef()
	if userID != "" && cfg.Client.SubscribeToUserPersonalChannel.Enabled && cfg.Client.SubscribeToUserPersonalChannel.SingleConnection {
		if err := h.enforceSingleUserConnection(c.ID(), userID); err != nil {
			return err
		}
	}
	toSubscribe, err := h.reboundChannels(cfg, userID, subs)
	if err != nil {
		return centrifuge.DisconnectServerError
	}
	if err := h.reboundTemplateSubscriptions(c, toSubscribe); err != nil {
		return err
	}
	if err := h.requireReboundFallback(c, userID, toSubscribe); err != nil {
		return err
	}
	return subscribeChannels(c, toSubscribe)
}

// reboundChannels returns the channels a rebound connection subscribes to: its personal channel, when it has a user and
// the personal channel is enabled, and the channels of its token. A personal channel which cannot be resolved is left
// out, and its error is returned with the other channels. subscribeRebound and the channel limit pre-check both take the
// channels from here, so they cannot drift apart.
func (h *Handler) reboundChannels(
	cfg *config.Config,
	userID string,
	subs map[string]centrifuge.SubscribeOptions,
) (map[string]centrifuge.SubscribeOptions, error) {
	toSubscribe := make(map[string]centrifuge.SubscribeOptions, len(subs)+1)
	var err error
	if userID != "" && cfg.Client.SubscribeToUserPersonalChannel.Enabled {
		var personalChannel string
		var personalOptions centrifuge.SubscribeOptions
		personalChannel, personalOptions, err = h.personalChannelSubscription(userID)
		if err == nil {
			toSubscribe[personalChannel] = personalOptions
		}
	}
	for channel, opts := range subs {
		if _, ok := toSubscribe[channel]; !ok {
			toSubscribe[channel] = opts
		}
	}
	return toSubscribe, err
}

// reboundChannelsExceedLimit reports whether a rebind of c to userID and the subscribe which follows it take c over
// client.channel_limit. The channels c keeps are counted first: a rebind to no user first drops the channels which
// unsubscribeNotAnonymous drops, so those are not counted. Then each channel of subscribeRebound which c does not keep is
// counted. A personal channel which cannot be resolved is not counted, as subscribeRebound disconnects for it. The limit
// is the one the node runs with, read at Setup. Without a limit it reports false.
func (h *Handler) reboundChannelsExceedLimit(
	c rebindableClient,
	userID string,
	subs map[string]centrifuge.SubscribeOptions,
	cfg *config.Config,
) bool {
	limit := h.runningChannelLimit
	if limit <= 0 {
		return false
	}
	toSubscribe, _ := h.reboundChannels(cfg, userID, subs)
	channels := c.ChannelsWithContext()
	kept := func(channel string, source uint8) bool {
		return userID != "" || h.keepsAnonymous(channel, source)
	}
	count := 0
	for channel, chCtx := range channels {
		if kept(channel, chCtx.Source) {
			count++
		}
	}
	for channel := range toSubscribe {
		if chCtx, ok := channels[channel]; ok && kept(channel, chCtx.Source) {
			continue
		}
		count++
	}
	return count > limit
}

// restorePersonalChannel subscribes a connection with a user to its personal channel when it is not subscribed to it. A
// downgrade removes the channel, and a rebind which Core refuses after the downgrade leaves it removed. The single
// connection of the user is not enforced again: the connection already holds its user. A personal channel which cannot
// be resolved, after a config reload removed its namespace, is not restored, and the connection keeps its channels: a
// refresh does not disconnect it, and a reconnect fails at connect with the same error.
func (h *Handler) restorePersonalChannel(c rebindableClient) error {
	cfg := h.cfgContainer.ConfigRef()
	if c.UserID() == "" || !cfg.Client.SubscribeToUserPersonalChannel.Enabled {
		return nil
	}
	personalChannel, personalOptions, err := h.personalChannelSubscription(c.UserID())
	if err != nil {
		return nil
	}
	return h.subscribeRestoredPersonal(c, personalChannel, personalOptions)
}

// subscribeChannels subscribes c to the channels of toSubscribe which it is not subscribed to yet.
func subscribeChannels(c rebindableClient, toSubscribe map[string]centrifuge.SubscribeOptions) error {
	for channel, opts := range toSubscribe {
		if c.IsSubscribed(channel) {
			continue
		}
		err := c.Subscribe(channel, subscribeOptionsOf(opts))
		if err != nil && !errors.Is(err, centrifuge.ErrorAlreadySubscribed) {
			log.Error().Err(err).Str("channel", channel).Str("client", c.ID()).Msg("error subscribing connection on rebind")
			return centrifuge.DisconnectServerError
		}
	}
	return nil
}

// subscribeOptionsOf returns a subscribe option which sets all the options of opts at once. Core's Subscribe takes
// options of this form.
func subscribeOptionsOf(opts centrifuge.SubscribeOptions) centrifuge.SubscribeOption {
	return func(target *centrifuge.SubscribeOptions) {
		*target = opts
	}
}
