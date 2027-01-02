package configtypes

import (
	"maps"
	"slices"
	"strings"
)

// rpcRegistryReservedHeaders are names the registry sets itself. A client must not be able to
// forward them to a target, so they are rejected in both header allow-lists.
var rpcRegistryReservedHeaders = []string{
	"authorization",
	"traceparent",
	"tracestate",
	"x-forwarded-for",
}

// RPCRegistryReservedHeaderPrefix is the prefix of header names the registry sets itself.
const RPCRegistryReservedHeaderPrefix = "x-centrifugo-"

// IsRPCRegistryReservedHeader reports whether name, in lower case, is a header the registry sets itself.
func IsRPCRegistryReservedHeader(name string) bool {
	return slices.Contains(rpcRegistryReservedHeaders, name) || strings.HasPrefix(name, RPCRegistryReservedHeaderPrefix)
}

// isRPCRegistryReservedMetadataKey reports whether a metadata key has the reserved prefix of the registry.
func isRPCRegistryReservedMetadataKey(key string) bool {
	return strings.HasPrefix(key, RPCRegistryReservedHeaderPrefix)
}

// HasRPCRegistryReservedMetadata reports whether metadata holds a key with the reserved prefix of the registry.
func HasRPCRegistryReservedMetadata(metadata map[string]string) bool {
	for key := range metadata {
		if isRPCRegistryReservedMetadataKey(key) {
			return true
		}
	}
	return false
}

// DeleteRPCRegistryReservedMetadata removes the keys with the reserved prefix of the registry from metadata.
func DeleteRPCRegistryReservedMetadata(metadata map[string]string) {
	maps.DeleteFunc(metadata, func(key string, _ string) bool {
		return isRPCRegistryReservedMetadataKey(key)
	})
}

// Auth classes a registry method can require. The empty string means the method
// states no class, which is allowed only when defaults.auth_class is set to a class
// other than anonymous.
const (
	RPCAuthClassAnonymous     = "anonymous"
	RPCAuthClassPending2FA    = "pending_2fa"
	RPCAuthClassAuthenticated = "authenticated"
	RPCAuthClassBot           = "bot"
)

// RPCAuthClasses lists every auth class name. Validation and the registry both rely on it.
var RPCAuthClasses = []string{
	RPCAuthClassAnonymous,
	RPCAuthClassPending2FA,
	RPCAuthClassAuthenticated,
	RPCAuthClassBot,
}

// Load balancing policies a registry target can use.
const (
	RPCLoadBalancingRoundRobin = "round_robin"
	RPCLoadBalancingPickFirst  = "pick_first"
	RPCLoadBalancingRingHash   = "ring_hash"
)

// RPCLoadBalancingPolicies lists every load balancing policy name.
var RPCLoadBalancingPolicies = []string{
	RPCLoadBalancingRoundRobin,
	RPCLoadBalancingPickFirst,
	RPCLoadBalancingRingHash,
}

// RPCRegistry configures the RPC method registry: a table which maps client RPC method
// names to gRPC methods of backend targets. Entries are either read from a separate file
// (File) or given inline (Defaults, Targets, Methods, mostly useful in tests). Both at once
// is an error.
type RPCRegistry struct {
	// Enabled turns the registry on. When disabled, the registry is not consulted.
	Enabled bool `mapstructure:"enabled" json:"enabled" envconfig:"enabled" yaml:"enabled" toml:"enabled" doc:"Enables the RPC method registry. When disabled, client RPC calls do not use it."`
	// File is a path to a JSON or YAML file with the registry entries. Format is chosen by extension.
	File string `mapstructure:"file" json:"file" envconfig:"file" yaml:"file" toml:"file" expose:"full" doc:"Path to a JSON or YAML file with the registry defaults, targets and methods. Format is chosen by file extension. Must not be combined with inline defaults, targets or methods."`
	// AuthClassClaim is a JWT claim holding the auth class of a connection.
	AuthClassClaim string `mapstructure:"auth_class_claim" json:"auth_class_claim" envconfig:"auth_class_claim" yaml:"auth_class_claim" toml:"auth_class_claim" expose:"full" doc:"JWT claim holding the auth class of a connection: pending_2fa, bot, authenticated or anonymous. Empty means connections are anonymous without a user and authenticated with one, and methods of class pending_2fa or bot are not allowed."`
	// PollInterval is how often the registry file is checked for changes. Zero means the file is read only at start and on a configuration reload.
	// The poll starts at process start, so a change of the value takes effect after a restart.
	PollInterval Duration `mapstructure:"poll_interval" json:"poll_interval" envconfig:"poll_interval" yaml:"poll_interval" toml:"poll_interval" doc:"How often the registry file is checked for changes, for example <<5s>>. A changed file is applied as a whole, and an invalid one keeps the current registry. Zero means the file is read only at start and on a configuration reload (SIGHUP). Read at start: a change of this value takes effect after a restart."`
	// PollMaxFileSize is the largest registry file in bytes which a poll reads. Zero means no limit.
	PollMaxFileSize int64 `mapstructure:"poll_max_file_size" json:"poll_max_file_size" envconfig:"poll_max_file_size" yaml:"poll_max_file_size" toml:"poll_max_file_size" expose:"full" doc:"Largest registry file in bytes which a poll of poll_interval reads. A larger file is refused by the poll, and the current registry stays. Zero means no limit. A reload on SIGHUP reads the file whole, so this limit does not apply to it."`
	// DrainTimeout is how long connections of removed or replaced targets are kept before they are closed.
	DrainTimeout Duration `mapstructure:"drain_timeout" default:"30s" json:"drain_timeout" envconfig:"drain_timeout" yaml:"drain_timeout" toml:"drain_timeout" doc:"How long connections of removed or replaced targets stay open before they are closed. Default <<30s>>."`
	// PendingMaxLifetime is the longest lifetime each connection token of class pending_2fa may have. Zero means no limit.
	PendingMaxLifetime Duration `mapstructure:"pending_2fa_max_lifetime" json:"pending_2fa_max_lifetime" envconfig:"pending_2fa_max_lifetime" yaml:"pending_2fa_max_lifetime" toml:"pending_2fa_max_lifetime" expose:"full" doc:"Longest lifetime of each connection token of class pending_2fa, for example <<5m>>: its exp minus the earlier of its iat and the check time. A token without exp, or without iat (an iat of 0 or below counts as absent), is over any limit. An issuer keeps its pending tokens shorter than the limit by its clock skew, as an iat ahead of the server's clock counts toward the lifetime. A token over the limit is refused at connect and at refresh with the invalid token disconnect. Under client.insecure a connection has no expiry, so the limit is checked at connect and at each refresh the client sends, and no later check runs. Zero means no limit. The limit bounds each token, not the connection, which lives as long as its issuer keeps refreshing it with tokens under the limit. The limit applies to tokens verified by the server, not to refreshes which the refresh proxy answers."`
	// Errors maps registry-originated errors to Centrifugo protocol errors.
	Errors RPCRegistryErrors `mapstructure:"errors" json:"errors" envconfig:"errors" yaml:"errors" toml:"errors" doc:"Protocol errors returned for registry-originated failures: unknown method, auth class mismatch, request too large and cancelled call."`
	// AppError configures which backend trailers carry application error code and type.
	AppError RPCRegistryAppError `mapstructure:"app_error" json:"app_error" envconfig:"app_error" yaml:"app_error" toml:"app_error" doc:"Names of gRPC trailers which carry the application error code and type returned by the backend."`
	// GRPCStatusToCodeTransforms overrides the default mapping of gRPC status codes to protocol errors.
	GRPCStatusToCodeTransforms RPCGRPCStatusToCodeTransforms `mapstructure:"grpc_status_to_code_transforms" json:"grpc_status_to_code_transforms" envconfig:"grpc_status_to_code_transforms" yaml:"grpc_status_to_code_transforms" toml:"grpc_status_to_code_transforms" doc:"Rules overriding the default mapping of gRPC status codes from backend targets to protocol errors or disconnects."`
	// Dedup configures exactly-once RPC: the records of non-idempotent calls with a msg_id.
	Dedup RPCDedup `mapstructure:"dedup" json:"dedup" envconfig:"dedup" yaml:"dedup" toml:"dedup" doc:"Exactly-once RPC: a retransmitted call of a non-idempotent method is answered from the record of its first call. Off by default."`
	// MaxInflightBytes is the node-wide budget of registry calls in flight, in bytes.
	MaxInflightBytes int64 `mapstructure:"max_inflight_bytes" json:"max_inflight_bytes" envconfig:"max_inflight_bytes" yaml:"max_inflight_bytes" toml:"max_inflight_bytes" expose:"full" doc:"Node-wide budget in bytes of registry calls in flight. A call costs its request bytes plus its response bound, and a call which would take the budget over the limit is refused with the overloaded error and the retry signal later. Zero means no budget. Read at start: a change takes effect after a restart."`
	// MemoryWatermarkBytes is the resident memory above which new registry calls are refused.
	MemoryWatermarkBytes int64 `mapstructure:"memory_watermark_bytes" json:"memory_watermark_bytes" envconfig:"memory_watermark_bytes" yaml:"memory_watermark_bytes" toml:"memory_watermark_bytes" expose:"full" doc:"Resident memory of the process in bytes above which new registry calls are refused with the overloaded error and the retry signal later. Refusals stop when the memory is under 90% of the watermark. Zero means off. Set it below GOMEMLIMIT or the container limit. Read at start: a change takes effect after a restart."`
	// RefuseExpiredTokens refuses a call of a method which is not anonymous when the token its connection would forward has expired.
	RefuseExpiredTokens bool `mapstructure:"refuse_expired_tokens" json:"refuse_expired_tokens" envconfig:"refuse_expired_tokens" yaml:"refuse_expired_tokens" toml:"refuse_expired_tokens" doc:"Refuses a call of a method which is not anonymous when the connection token it would forward has expired by the server clock. The call is not executed: the client gets errors.token_expired, a temporary error whose metadata has <<x-centrifugo-retry>> set to <<later>>. Needs client-side refresh, so it can't be used with client.insecure or client.proxy.refresh.enabled."`
	// Identity configures the node-signed identity credential, which a method forwards when its credential is identity.
	Identity RPCRegistryIdentity `mapstructure:"identity" json:"identity" envconfig:"identity" yaml:"identity" toml:"identity" doc:"Node-signed identity credential: an HS256 token which a method with credential <<identity>> forwards instead of the connection token. Off unless key is set. Read at start: a change needs a restart."`

	// Defaults are applied to every method which does not set the field itself.
	Defaults RPCMethodDefaults `mapstructure:"defaults" json:"defaults" envconfig:"defaults" yaml:"defaults" toml:"defaults" doc:"Defaults applied to methods and targets which do not set the field themselves. Set <<auth_class>> here, or every method must state its own class."`
	// Targets are gRPC backends the methods call. Inline alternative to File.
	Targets []RPCTarget `mapstructure:"targets" json:"targets" envconfig:"targets" yaml:"targets" toml:"targets" doc:"gRPC backend targets the registry methods call. Use this or <<file>>, not both."`
	// Methods are the registry entries. Inline alternative to File.
	Methods []RPCMethod `mapstructure:"methods" json:"methods" envconfig:"methods" yaml:"methods" toml:"methods" doc:"Registry entries: client RPC method names mapped to gRPC methods of targets. Use this or <<file>>, not both."`
}

// Credentials a registry method can forward.
const (
	RPCCredentialBearer   = "bearer"
	RPCCredentialIdentity = "identity"
)

// RPCRegistryIdentity configures the node-signed identity credential: an HS256 token which the node signs once per
// connection, from the verified connection token, and which a method with credential identity forwards.
type RPCRegistryIdentity struct {
	// Key is the HS256 key which signs identities. It is a secret, so it is not shown by the config output.
	Key string `mapstructure:"key" json:"key" envconfig:"key" yaml:"key" toml:"key" expose:"secret" doc:"HS256 key which signs the identity credential, 32 bytes or more. Every service which verifies identities needs it, so set it only where those services are trusted as the node is. Read at start: a change needs a restart."`
	// Kid is the kid header of every identity.
	Kid string `mapstructure:"kid" json:"kid" envconfig:"kid" yaml:"kid" toml:"kid" expose:"full" doc:"kid header of every identity. Required with key. Letters, digits and the characters _ . : / -, up to 128. Read at start: a change needs a restart."`
	// Issuer is the iss claim of every identity.
	Issuer string `mapstructure:"issuer" json:"issuer" envconfig:"issuer" yaml:"issuer" toml:"issuer" expose:"full" doc:"iss claim of every identity. Required with key. Read at start: a change needs a restart."`
	// Audience is the aud claim of every identity.
	Audience string `mapstructure:"audience" json:"audience" envconfig:"audience" yaml:"audience" toml:"audience" expose:"full" doc:"aud claim of every identity, a single string. Required with key. Read at start: a change needs a restart."`
	// Claims are the claims copied from the verified connection token into every identity.
	Claims []string `mapstructure:"claims" json:"claims" envconfig:"claims" yaml:"claims" toml:"claims" expose:"full" doc:"Claims copied from the verified connection token into every identity, in this order, with their JSON values unchanged. A name matches a top-level key exactly, and a missing claim is omitted. Names must be unique, and not iss, aud, sub, auth_class, iat, exp or nbf, which the node sets itself. Read at start: a change needs a restart."`
	// DropBearerTokens makes connections keep no raw connection token, only the identity.
	DropBearerTokens bool `mapstructure:"drop_bearer_tokens" json:"drop_bearer_tokens" envconfig:"drop_bearer_tokens" yaml:"drop_bearer_tokens" toml:"drop_bearer_tokens" doc:"Connections keep only the identity and no raw connection token, so every method which is not anonymous must have credential identity. Needs key. Read at start: a change needs a restart."`
}

// RPCRegistryErrors holds the protocol errors returned for registry-originated failures.
type RPCRegistryErrors struct {
	// UnknownMethod is returned when a client calls a method missing from the registry.
	UnknownMethod RPCRegistryError `mapstructure:"unknown_method" json:"unknown_method" envconfig:"unknown_method" yaml:"unknown_method" toml:"unknown_method" doc:"Error returned when the called method is not in the registry."`
	// AuthClass is returned when the connection does not satisfy the method auth class.
	AuthClass RPCRegistryError `mapstructure:"auth_class" json:"auth_class" envconfig:"auth_class" yaml:"auth_class" toml:"auth_class" doc:"Error returned when the connection does not satisfy the auth class of the method."`
	// RequestTooLarge is returned when the request data exceeds the method limit.
	RequestTooLarge RPCRegistryError `mapstructure:"request_too_large" json:"request_too_large" envconfig:"request_too_large" yaml:"request_too_large" toml:"request_too_large" doc:"Error returned when the request exceeds the max request size of the method."`
	// ResponseTooLarge is returned when the backend's reply is over the response bound of the call. Unset, request_too_large is returned instead.
	ResponseTooLarge RPCRegistryError `mapstructure:"response_too_large" json:"response_too_large" envconfig:"response_too_large" yaml:"response_too_large" toml:"response_too_large" doc:"Error returned when the backend's reply is over the response bound of the call. The call ran, so the error is not temporary, carries no retry signal, and is kept as the answer of a recorded call. A zero code means request_too_large is returned instead."`
	// Cancelled is returned when the client cancels a call.
	Cancelled RPCRegistryError `mapstructure:"cancelled" json:"cancelled" envconfig:"cancelled" yaml:"cancelled" toml:"cancelled" doc:"Error returned when the client cancels the call."`
	// MsgIDInvalid is returned when the msg_id of a call is outside the dedup window.
	MsgIDInvalid RPCRegistryError `mapstructure:"msg_id_invalid" json:"msg_id_invalid" envconfig:"msg_id_invalid" yaml:"msg_id_invalid" toml:"msg_id_invalid" doc:"Error returned when the msg_id of a call is outside the dedup window or above 53 bits. The reply carries the server time, so the client can correct its clock. The error metadata has <<x-centrifugo-retry>> set to <<new_msg_id>> on a first transmission: the call was not executed, and the client sends it again with a new msg_id. A retransmit gets no key, since its call may have run. A cancel whose msg_id is outside the window gets no key either, since a cancel is not sent again."`
	// MsgIDReused is returned when a msg_id is sent again with a different method or data.
	MsgIDReused RPCRegistryError `mapstructure:"msg_id_reused" json:"msg_id_reused" envconfig:"msg_id_reused" yaml:"msg_id_reused" toml:"msg_id_reused" doc:"Error returned when a msg_id is sent again with another method or data than its first call. The first call is neither joined nor answered."`
	// ResultEvicted is returned to a retransmit whose answer was not kept, because the reply was over the size limit.
	ResultEvicted RPCRegistryError `mapstructure:"result_evicted" json:"result_evicted" envconfig:"result_evicted" yaml:"result_evicted" toml:"result_evicted" doc:"Error returned to a retransmit whose call ran, but whose reply was not kept: the reply was over the dedup size limit. The call is not run again."`
	// Overloaded is returned to a call refused by admission: the in-flight budget or the memory watermark.
	Overloaded RPCRegistryError `mapstructure:"overloaded" json:"overloaded" envconfig:"overloaded" yaml:"overloaded" toml:"overloaded" doc:"Temporary error returned to a call which admission refused, because the in-flight budget or the memory watermark is reached. The call was not executed, so the error metadata has <<x-centrifugo-retry>> set to <<later>>."`
	// TokenExpired is returned to a call refused because the token it would forward has expired.
	TokenExpired RPCRegistryError `mapstructure:"token_expired" json:"token_expired" envconfig:"token_expired" yaml:"token_expired" toml:"token_expired" doc:"Temporary error returned when refuse_expired_tokens refuses a call because the token it would forward has expired. The call was not executed, so the error metadata has <<x-centrifugo-retry>> set to <<later>>."`
	// RateLimited is returned to an RPC call which a rate limit refuses, when the method is in the registry.
	RateLimited RPCRegistryError `mapstructure:"rate_limited" json:"rate_limited" envconfig:"rate_limited" yaml:"rate_limited" toml:"rate_limited" doc:"Error returned to an RPC call which a rate limit refuses, when the method is in the registry. A zero code keeps 111 too many requests with no metadata. Otherwise the error is temporary, its metadata has <<x-centrifugo-retry-after>> set to the wait in whole seconds, rounded up and at least 1, and it never carries <<x-centrifugo-retry>>. The app_type may hold <<{retry_after}>>, which each refusal replaces with the same whole seconds, so <<QUOTA_WAIT_{retry_after}>> gives <<QUOTA_WAIT_17>> for a wait of 17 seconds. The placeholder occurs once, at the end of the app type after an underscore, and no other error takes it. The code must be 0 or between 400 and 1999."`
	// DedupUnavailable is returned to a tracked call when the dedup store fails. It is sent as temporary.
	DedupUnavailable RPCRegistryError `mapstructure:"dedup_unavailable" json:"dedup_unavailable" envconfig:"dedup_unavailable" yaml:"dedup_unavailable" toml:"dedup_unavailable" doc:"Temporary error returned to a tracked call when the dedup store fails, with on_store_error fail_closed, or when the call it joined times out. Clients retry it later. In these cases the error metadata has <<x-centrifugo-retry>> set to <<later>>: the call was not executed, and the client sends it again later with the same msg_id. Under fail_open, a call whose msg_id already runs on its connection gets this error without the key, and the client must not send it again. A call it joined whose owner panicked gets this error without the key, and so does a retransmit of its msg_id: the call may have run, so it is not run again."`
}

// RPCRegistryError is a protocol error with optional application-level code and type.
type RPCRegistryError struct {
	// Code is the Centrifugo protocol error code.
	Code uint32 `mapstructure:"code" json:"code" envconfig:"code" yaml:"code" toml:"code" doc:"Centrifugo protocol error code."`
	// Message is a human-readable error message.
	Message string `mapstructure:"message" json:"message" envconfig:"message" yaml:"message" toml:"message" expose:"full" doc:"Human-readable error message sent to the client."`
	// AppCode is an application error code. Zero means not set.
	AppCode int32 `mapstructure:"app_code" json:"app_code" envconfig:"app_code" yaml:"app_code" toml:"app_code" doc:"Application-level error code. Zero means not set."`
	// AppType is an application error type. Empty means not set.
	AppType string `mapstructure:"app_type" json:"app_type" envconfig:"app_type" yaml:"app_type" toml:"app_type" expose:"full" doc:"Application-level error type. Empty means not set."`
}

// RPCRegistryAppError names the gRPC trailers carrying application error details.
type RPCRegistryAppError struct {
	// CodeKey is the name of the trailer with the application error code.
	CodeKey string `mapstructure:"code_key" default:"app-code" json:"code_key" envconfig:"code_key" yaml:"code_key" toml:"code_key" expose:"full" doc:"Name of the gRPC trailer carrying the application error code. Default <<app-code>>."`
	// TypeKey is the name of the trailer with the application error type.
	TypeKey string `mapstructure:"type_key" default:"app-type" json:"type_key" envconfig:"type_key" yaml:"type_key" toml:"type_key" expose:"full" doc:"Name of the gRPC trailer carrying the application error type. Default <<app-type>>."`
}

// RPCGRPCStatusToCodeTransforms is a list of gRPC status to protocol error rules.
type RPCGRPCStatusToCodeTransforms []RPCGRPCStatusToCodeTransform

// RPCGRPCStatusToCodeTransform maps one gRPC status to a protocol error or disconnect.
type RPCGRPCStatusToCodeTransform struct {
	// Status is a gRPC status code name, for example UNAUTHENTICATED.
	Status string `mapstructure:"status" json:"status" envconfig:"status" yaml:"status" toml:"status" expose:"full" doc:"gRPC status code name to match, for example <<UNAUTHENTICATED>>."`
	// ToError is a transform to protocol error.
	ToError RPCTransformError `mapstructure:"to_error" json:"to_error" envconfig:"to_error" yaml:"to_error" toml:"to_error" doc:"Protocol error to return when the gRPC status matches."`
	// ToDisconnect is a transform to protocol disconnect.
	ToDisconnect TransformDisconnect `mapstructure:"to_disconnect" json:"to_disconnect" envconfig:"to_disconnect" yaml:"to_disconnect" toml:"to_disconnect" doc:"Disconnect to send when the gRPC status matches."`
}

// RPCMethodDefaults are defaults for registry methods and targets.
type RPCMethodDefaults struct {
	// AuthClass is the auth class of methods which do not set one.
	AuthClass string `mapstructure:"auth_class" json:"auth_class" envconfig:"auth_class" yaml:"auth_class" toml:"auth_class" expose:"full" doc:"Auth class of methods which do not set one: anonymous, pending_2fa, authenticated or bot. Empty means every method must set its own class. Never defaults to anonymous."`
	// Timeout is the call timeout of methods and targets which do not set one.
	Timeout Duration `mapstructure:"timeout" json:"timeout" envconfig:"timeout" yaml:"timeout" toml:"timeout" doc:"Call timeout for methods and targets which do not set one. Zero means the built-in default of <<5s>>."`
	// MaxRequestBytes is the request size limit of methods which do not set one.
	MaxRequestBytes int `mapstructure:"max_request_bytes" json:"max_request_bytes" envconfig:"max_request_bytes" yaml:"max_request_bytes" toml:"max_request_bytes" doc:"Request size limit in bytes for methods which do not set one. Zero means the built-in default of 64 KiB."`
	// MaxResponseBytes is the response size limit of methods and targets which do not set one.
	MaxResponseBytes int `mapstructure:"max_response_bytes" json:"max_response_bytes" envconfig:"max_response_bytes" yaml:"max_response_bytes" toml:"max_response_bytes" doc:"Response size limit in bytes for methods and targets which do not set one. Zero means the built-in default of 1 MiB."`
	// Idempotent is the default idempotency of methods. Calls of non-idempotent methods are deduplicated when rpc.registry.dedup is enabled.
	Idempotent bool `mapstructure:"idempotent" json:"idempotent" envconfig:"idempotent" yaml:"idempotent" toml:"idempotent" doc:"Default for methods which do not set idempotent. A call of a non-idempotent method with a msg_id is deduplicated when rpc.registry.dedup is enabled; an idempotent one is re-executed on retransmit and cancelled on disconnect."`
	// Credential is the credential of methods and targets which do not set one.
	Credential string `mapstructure:"credential" json:"credential" envconfig:"credential" yaml:"credential" toml:"credential" expose:"full" doc:"Credential a call forwards to the target: <<bearer>> for the connection token, or <<identity>> for the node-signed identity, which needs rpc.registry.identity.key. Empty means <<bearer>>. Methods and targets which do not set it inherit this value."`
}

// RPCTarget is a gRPC backend the registry methods call.
type RPCTarget struct {
	// Name is the unique name of the target, referenced by methods.
	Name string `mapstructure:"name" json:"name" envconfig:"name" yaml:"name" toml:"name" expose:"full" doc:"Unique name of the target. Methods reference the target by this name."`
	// Endpoint is the gRPC address of the target, for example dns:///service.example:9000.
	Endpoint string `mapstructure:"endpoint" json:"endpoint" envconfig:"endpoint" yaml:"endpoint" toml:"endpoint" expose:"full" doc:"gRPC address of the target, for example <<dns:///service.example:9000>>."`
	// LoadBalancing is the gRPC load balancing policy.
	LoadBalancing string `mapstructure:"load_balancing" default:"round_robin" json:"load_balancing" envconfig:"load_balancing" yaml:"load_balancing" toml:"load_balancing" expose:"full" doc:"gRPC load balancing policy: <<round_robin>> (default), <<pick_first>> or <<ring_hash>>. The ring_hash policy picks the replica by a consistent hash of the affinity_header value, and needs affinity_header."`
	// AffinityHeader is the name of the per-call header whose value picks the replica under ring_hash.
	AffinityHeader string `mapstructure:"affinity_header" json:"affinity_header" envconfig:"affinity_header" yaml:"affinity_header" toml:"affinity_header" expose:"full" doc:"Lower-case name of the per-call header whose value picks the replica under the ring_hash policy. Required with ring_hash, refused with other policies. The method must list it in headers to forward it. The server does not parse the value."`
	// Timeout is the call timeout for methods of this target which do not set one.
	Timeout Duration `mapstructure:"timeout" json:"timeout" envconfig:"timeout" yaml:"timeout" toml:"timeout" doc:"Call timeout for methods of this target which do not set one. Zero means the defaults apply."`
	// MaxRequestBytes is the request size limit for methods of this target which do not set one.
	MaxRequestBytes int `mapstructure:"max_request_bytes" json:"max_request_bytes" envconfig:"max_request_bytes" yaml:"max_request_bytes" toml:"max_request_bytes" doc:"Request size limit in bytes for methods of this target which do not set one. Zero means the defaults apply."`
	// MaxResponseBytes is the response size limit for methods of this target which do not set one.
	MaxResponseBytes int `mapstructure:"max_response_bytes" json:"max_response_bytes" envconfig:"max_response_bytes" yaml:"max_response_bytes" toml:"max_response_bytes" doc:"Response size limit in bytes for methods of this target which do not set one. Zero means the defaults apply."`
	// EmulatedHeaders are connect-time client headers forwarded to the target.
	EmulatedHeaders []string `mapstructure:"emulated_headers" json:"emulated_headers" envconfig:"emulated_headers" yaml:"emulated_headers" toml:"emulated_headers" expose:"full" doc:"Names of connect-time client headers forwarded to the target. Lower-case. Reserved names are rejected."`
	// GRPC is the gRPC client configuration of the target: TLS, credentials, compression and static metadata.
	GRPC ProxyCommonGRPC `mapstructure:"grpc" json:"grpc" envconfig:"grpc" yaml:"grpc" toml:"grpc" doc:"gRPC client configuration of the target: TLS, credentials, compression and static metadata."`
	// Credential is the credential of the methods of this target which do not set one.
	Credential string `mapstructure:"credential" json:"credential" envconfig:"credential" yaml:"credential" toml:"credential" expose:"full" doc:"Credential the methods of this target forward when they do not set one: <<bearer>> or <<identity>>. Empty inherits defaults.credential."`
}

// RPCMethod is one registry entry: a client RPC method mapped to a gRPC method of a target.
type RPCMethod struct {
	// Method is the client RPC method name, unique in the registry.
	Method string `mapstructure:"method" json:"method" envconfig:"method" yaml:"method" toml:"method" expose:"full" doc:"Client RPC method name. Must be unique in the registry."`
	// GRPCMethod is the full gRPC method path, for example /example.v1.UserService/GetUser.
	GRPCMethod string `mapstructure:"grpc_method" json:"grpc_method" envconfig:"grpc_method" yaml:"grpc_method" toml:"grpc_method" expose:"full" doc:"Full gRPC method path, for example <</example.v1.UserService/GetUser>>."`
	// Target is the name of the target the method is called on.
	Target string `mapstructure:"target" json:"target" envconfig:"target" yaml:"target" toml:"target" expose:"full" doc:"Name of the target the method is called on."`
	// AuthClass is the auth class the connection must satisfy to call the method.
	AuthClass string `mapstructure:"auth_class" json:"auth_class" envconfig:"auth_class" yaml:"auth_class" toml:"auth_class" expose:"full" doc:"Auth class the connection must satisfy: anonymous, pending_2fa, authenticated or bot. Empty inherits defaults.auth_class."`
	// Timeout is the call timeout of the method.
	Timeout Duration `mapstructure:"timeout" json:"timeout" envconfig:"timeout" yaml:"timeout" toml:"timeout" doc:"Call timeout of the method. Zero inherits the target or defaults."`
	// MaxRequestBytes is the request size limit of the method.
	MaxRequestBytes int `mapstructure:"max_request_bytes" json:"max_request_bytes" envconfig:"max_request_bytes" yaml:"max_request_bytes" toml:"max_request_bytes" doc:"Request size limit in bytes of the method. Zero inherits the defaults."`
	// MaxResponseBytes is the response size limit of the method.
	MaxResponseBytes int `mapstructure:"max_response_bytes" json:"max_response_bytes" envconfig:"max_response_bytes" yaml:"max_response_bytes" toml:"max_response_bytes" doc:"Response size limit in bytes of the method. Zero inherits the target or defaults."`
	// Idempotent overrides the default idempotency of the method. Nil inherits defaults.idempotent.
	Idempotent *bool `mapstructure:"idempotent" json:"idempotent" envconfig:"idempotent" yaml:"idempotent" toml:"idempotent" doc:"Idempotency of the method: a call of a non-idempotent method with a msg_id is deduplicated when rpc.registry.dedup is enabled. Unset inherits defaults.idempotent."`
	// Headers are per-call client headers forwarded to the target.
	Headers []string `mapstructure:"headers" json:"headers" envconfig:"headers" yaml:"headers" toml:"headers" expose:"full" doc:"Names of per-call client headers forwarded to the target. Lower-case. Reserved names are rejected."`
	// ErrorMetadata lists backend trailer keys copied into the protocol error metadata.
	ErrorMetadata []string `mapstructure:"error_metadata" json:"error_metadata" envconfig:"error_metadata" yaml:"error_metadata" toml:"error_metadata" expose:"full" doc:"Backend trailer keys copied into the protocol error metadata. Lower-case. Names that start with x-centrifugo- are dropped at runtime."`
	// ResponseSizeHint bounds the reply of a call by a size the request names. Nil means every call is bounded by MaxResponseBytes.
	ResponseSizeHint *RPCResponseSizeHint `mapstructure:"response_size_hint" json:"response_size_hint" envconfig:"response_size_hint" yaml:"response_size_hint" toml:"response_size_hint" doc:"Bounds the reply of a call by the payload size its request names, so a small read reserves a small budget. Unset means every call reserves max_response_bytes."`
	// Credential is the credential this method forwards to its target.
	Credential string `mapstructure:"credential" json:"credential" envconfig:"credential" yaml:"credential" toml:"credential" expose:"full" doc:"Credential this method forwards to its target: <<bearer>> for the connection token, or <<identity>> for the node-signed identity. Empty inherits the target, then defaults.credential, then <<bearer>>. An anonymous method forwards no credential."`
}

// RPCResponseSizeHint names the request field which holds the payload size a call asks for.
type RPCResponseSizeHint struct {
	// RequestField is the field number of a varint field of the request message, which holds the payload bytes asked for.
	RequestField int `mapstructure:"request_field" json:"request_field" envconfig:"request_field" yaml:"request_field" toml:"request_field" expose:"full" doc:"Field number of a varint field (int32, int64, uint32 or uint64) of the request message, which holds the number of payload bytes the call asks for. From 1 to 536870911."`
	// OverheadBytes is added to the hint for the envelope of the reply. Zero means the default.
	OverheadBytes int `mapstructure:"overhead_bytes" json:"overhead_bytes" envconfig:"overhead_bytes" yaml:"overhead_bytes" toml:"overhead_bytes" expose:"full" doc:"Bytes added to the hinted size for the envelope of the reply. Zero means the default of 1024."`
}

// RPCRegistryFile is the content of the registry file.
type RPCRegistryFile struct {
	// Version is the format version of the file. Must be 1.
	Version int `mapstructure:"version" json:"version" envconfig:"version" yaml:"version" toml:"version" doc:"Format version of the registry file. Must be <<1>>."`
	// Defaults are applied to methods and targets which do not set the field themselves.
	Defaults RPCMethodDefaults `mapstructure:"defaults" json:"defaults" envconfig:"defaults" yaml:"defaults" toml:"defaults" doc:"Defaults applied to methods and targets which do not set the field themselves."`
	// Targets are gRPC backend targets.
	Targets []RPCTarget `mapstructure:"targets" json:"targets" envconfig:"targets" yaml:"targets" toml:"targets" doc:"gRPC backend targets the registry methods call."`
	// Methods are the registry entries.
	Methods []RPCMethod `mapstructure:"methods" json:"methods" envconfig:"methods" yaml:"methods" toml:"methods" doc:"Registry entries: client RPC method names mapped to gRPC methods of targets."`
}
