package config

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"google.golang.org/protobuf/encoding/protowire"
)

// rpcRingHashSetRequestHashKeyEnv is the environment variable which gRPC reads to decide whether a ring_hash balancer
// hashes the value of its request header. When it is set to false, gRPC hashes at random.
const rpcRingHashSetRequestHashKeyEnv = "GRPC_EXPERIMENTAL_RING_HASH_SET_REQUEST_HASH_KEY"

// rpcMemoryWatermarkMinBytes is the smallest memory watermark which is not off. Every Go process has more than 1 MiB
// resident, so a smaller watermark trips on the first sample and never recovers: a mistake, not a limit. The floor does
// not guard a larger watermark, which may still refuse calls while the resident memory is over it, see the README.
const rpcMemoryWatermarkMinBytes int64 = 1 << 20

var rpcAffinityHeaderRe = regexp.MustCompile(`^[a-z0-9_.-]{1,64}$`)

// validateRPCRegistryLimits checks the limits of an enabled registry which can never work: an admission cost over the
// budget, an affinity routing which cannot pick a replica, and a response size hint which bounds nothing. Limits which
// depend on bandwidth, latency or the window of an SDK are documented, not checked.
func validateRPCRegistryLimits(reg configtypes.RPCRegistry, file configtypes.RPCRegistryFile) error {
	checks := []func(configtypes.RPCRegistry, configtypes.RPCRegistryFile) error{
		validateRPCAdmissionBudget,
		validateRPCAffinity,
		validateRPCResponseSizeHints,
		validateRPCRegistryCredentials,
	}
	for _, check := range checks {
		err := check(reg, file)
		if err != nil {
			return err
		}
	}
	return nil
}

// rpcTargetsByName returns the targets of file by name.
func rpcTargetsByName(file configtypes.RPCRegistryFile) map[string]configtypes.RPCTarget {
	targets := make(map[string]configtypes.RPCTarget, len(file.Targets))
	for _, target := range file.Targets {
		targets[target.Name] = target
	}
	return targets
}

// validateRPCAdmissionBudget checks the admission keys. The budget must not be negative, and a method whose smallest
// cost is over the budget could never run, since every call costs at least its response bound.
func validateRPCAdmissionBudget(reg configtypes.RPCRegistry, file configtypes.RPCRegistryFile) error {
	if reg.MaxInflightBytes < 0 {
		return fmt.Errorf("rpc.registry.max_inflight_bytes: must not be negative, got %d", reg.MaxInflightBytes)
	}
	if reg.MemoryWatermarkBytes < 0 {
		return fmt.Errorf("rpc.registry.memory_watermark_bytes: must not be negative, got %d", reg.MemoryWatermarkBytes)
	}
	if reg.MemoryWatermarkBytes > 0 && reg.MemoryWatermarkBytes < rpcMemoryWatermarkMinBytes {
		return fmt.Errorf("rpc.registry.memory_watermark_bytes: must be 0 or at least %d, got %d", rpcMemoryWatermarkMinBytes, reg.MemoryWatermarkBytes)
	}
	if reg.MaxInflightBytes == 0 {
		return nil
	}
	targets := rpcTargetsByName(file)
	for _, method := range file.Methods {
		limits := configtypes.ResolveRPCMethodLimits(method, targets[method.Target], file.Defaults)
		cost := rpcSmallestAdmissionCost(method, limits)
		if cost > reg.MaxInflightBytes {
			return fmt.Errorf("rpc registry method %q: a call costs at least %d bytes, which exceeds rpc.registry.max_inflight_bytes (%d): the method can never run", method.Method, cost, reg.MaxInflightBytes)
		}
	}
	return nil
}

// rpcSmallestAdmissionCost returns a lower bound of the cost a call of method can be admitted with. A call costs its
// request bytes plus its response bound, and a request may be empty, so the smallest cost is the smallest response
// bound: the response limit, or for a hinted method the overhead and one byte, the smallest hint which bounds a reply.
// The request limit is not added: a call under the budget is admitted whatever its request size.
func rpcSmallestAdmissionCost(method configtypes.RPCMethod, limits configtypes.RPCMethodLimits) int64 {
	response := limits.MaxResponseBytes
	if method.ResponseSizeHint != nil {
		hinted := configtypes.ResolvedResponseSizeOverhead(*method.ResponseSizeHint) + 1
		if hinted < response {
			response = hinted
		}
	}
	return int64(response)
}

// validateRPCAffinity checks the affinity routing of the targets: ring_hash and affinity_header come together, the
// header name is a valid one which a method forwards, and gRPC does not disable the hash key of the balancer.
func validateRPCAffinity(_ configtypes.RPCRegistry, file configtypes.RPCRegistryFile) error {
	usesRingHash := false
	for _, target := range file.Targets {
		if target.LoadBalancing != configtypes.RPCLoadBalancingRingHash {
			if target.AffinityHeader != "" {
				return fmt.Errorf("rpc registry target %q: affinity_header requires load_balancing: ring_hash", target.Name)
			}
			continue
		}
		usesRingHash = true
		err := validateRPCAffinityTarget(target, file.Methods)
		if err != nil {
			return err
		}
	}
	if usesRingHash && strings.EqualFold(os.Getenv(rpcRingHashSetRequestHashKeyEnv), "false") {
		return fmt.Errorf("rpc registry: a target uses ring_hash, but %s is false: gRPC would drop the affinity header and hash at random", rpcRingHashSetRequestHashKeyEnv)
	}
	return nil
}

// validateRPCAffinityTarget checks one ring_hash target: its header name, and that a method of the target forwards it.
func validateRPCAffinityTarget(target configtypes.RPCTarget, methods []configtypes.RPCMethod) error {
	name := target.AffinityHeader
	if name == "" {
		return fmt.Errorf("rpc registry target %q: ring_hash needs affinity_header", target.Name)
	}
	if !rpcAffinityHeaderRe.MatchString(name) {
		return fmt.Errorf("rpc registry target %q: affinity_header %q must match %s", target.Name, name, rpcAffinityHeaderRe.String())
	}
	err := validateRPCHeaderNames([]string{name}, "affinity_header")
	if err != nil {
		return fmt.Errorf("rpc registry target %q: %w", target.Name, err)
	}
	if strings.HasSuffix(name, "-bin") {
		return fmt.Errorf("rpc registry target %q: affinity_header %q is reserved, or ends with -bin", target.Name, name)
	}
	forwarded := slices.ContainsFunc(methods, func(method configtypes.RPCMethod) bool {
		return method.Target == target.Name && slices.Contains(method.Headers, name)
	})
	if !forwarded {
		return fmt.Errorf("rpc registry target %q: no method forwards affinity_header %q", target.Name, name)
	}
	return nil
}

// validateRPCResponseSizeHints checks the response size hints of the methods: the field must be a valid field number,
// and the overhead must leave room under the response limit, so a hint can never bound a reply to nothing.
func validateRPCResponseSizeHints(_ configtypes.RPCRegistry, file configtypes.RPCRegistryFile) error {
	targets := rpcTargetsByName(file)
	for _, method := range file.Methods {
		hint := method.ResponseSizeHint
		if hint == nil {
			continue
		}
		if hint.RequestField < 1 || hint.RequestField > int(protowire.MaxValidNumber) {
			return fmt.Errorf("rpc registry method %q: response_size_hint.request_field must be from 1 to %d, got %d", method.Method, protowire.MaxValidNumber, hint.RequestField)
		}
		if hint.OverheadBytes < 0 {
			return fmt.Errorf("rpc registry method %q: response_size_hint.overhead_bytes must not be negative, got %d", method.Method, hint.OverheadBytes)
		}
		overhead := configtypes.ResolvedResponseSizeOverhead(*hint)
		limits := configtypes.ResolveRPCMethodLimits(method, targets[method.Target], file.Defaults)
		if overhead >= limits.MaxResponseBytes {
			return fmt.Errorf("rpc registry method %q: response_size_hint.overhead_bytes %d must be less than max_response_bytes %d", method.Method, overhead, limits.MaxResponseBytes)
		}
	}
	return nil
}

// rpcRegistryLimitWarnings returns a warning for each method limit which the transports, the reply queue of the node or
// the admission budget cannot carry. The method still serves every request under the transport limit and every reply
// under the queue limit, and only its own bound is out of reach, so these are warnings and not errors: one registry file
// shared by fleets with different transports is the expected case. The node limits come from the whole config, so this
// is not a file check.
func rpcRegistryLimitWarnings(c Config, file configtypes.RPCRegistryFile) []string {
	var warnings []string
	var longestTimeout time.Duration
	targets := rpcTargetsByName(file)
	for _, method := range file.Methods {
		limits := configtypes.ResolveRPCMethodLimits(method, targets[method.Target], file.Defaults)
		longestTimeout = max(longestTimeout, limits.Timeout)
		warnings = append(warnings, rpcRequestLimitWarnings(c, method.Method, limits.MaxRequestBytes)...)
		if c.Client.QueueMaxSize > 0 && limits.MaxResponseBytes > c.Client.QueueMaxSize {
			warnings = append(warnings, fmt.Sprintf("rpc registry method %q: max_response_bytes %d exceeds client.queue_max_size (%d): a reply of that size would disconnect the client as slow", method.Method, limits.MaxResponseBytes, c.Client.QueueMaxSize))
		}
		warning := rpcAdmissionCostWarning(c.RPC.Registry.MaxInflightBytes, method, limits)
		if warning != "" {
			warnings = append(warnings, warning)
		}
	}
	warning := rpcDrainWarning(c.RPC.Registry.DrainTimeout.ToDuration(), longestTimeout)
	if warning != "" {
		warnings = append(warnings, warning)
	}
	return warnings
}

// rpcDrainWarning returns the warning of a drain timeout below the longest method timeout, or the empty string. The
// connections of removed or replaced targets close when the drain ends, so a shorter drain closes them under the calls
// of that method. Zero closes them at once. A non-idempotent call cut this way is recorded as final, so this is a
// warning and not a refusal: the config keeps loading.
func rpcDrainWarning(drain time.Duration, longestTimeout time.Duration) string {
	if drain >= longestTimeout {
		return ""
	}
	return fmt.Sprintf("rpc.registry.drain_timeout %s is below the longest method timeout %s: connections of removed or replaced targets close under the calls of that method", drain, longestTimeout)
}

// rpcAdmissionCostWarning returns the warning of a method whose full-size request costs more than the in-flight budget,
// or the empty string. A hinted method is not checked: its response bound follows the request, so a full-size request
// with a small hint costs less than the limit. The cost of an unhinted call is its request bytes plus max_response_bytes.
func rpcAdmissionCostWarning(budget int64, method configtypes.RPCMethod, limits configtypes.RPCMethodLimits) string {
	if budget <= 0 || method.ResponseSizeHint != nil {
		return ""
	}
	cost := int64(limits.MaxRequestBytes) + int64(limits.MaxResponseBytes)
	if cost <= budget {
		return ""
	}
	return fmt.Sprintf("rpc registry method %q: a request of max_request_bytes %d costs %d, over max_inflight_bytes (%d): requests of that size are always refused", method.Method, limits.MaxRequestBytes, cost, budget)
}

// rpcRequestLimitWarnings returns the warnings of one method request limit over the message limit of each bidirectional
// transport the node serves. The emulation transports share the request bound of the emulation endpoint.
func rpcRequestLimitWarnings(c Config, method string, maxRequestBytes int) []string {
	var warnings []string
	if !c.WebSocket.Disabled && maxRequestBytes > c.WebSocket.MessageSizeLimit {
		warnings = append(warnings, rpcRequestLimitWarning(method, maxRequestBytes, "websocket.message_size_limit", c.WebSocket.MessageSizeLimit))
	}
	if c.WebTransport.Enabled && maxRequestBytes > c.WebTransport.MessageSizeLimit {
		warnings = append(warnings, rpcRequestLimitWarning(method, maxRequestBytes, "webtransport.message_size_limit", c.WebTransport.MessageSizeLimit))
	}
	emulation := c.HTTPStream.Enabled || c.SSE.Enabled
	if emulation && maxRequestBytes > c.Emulation.MaxRequestBodySize {
		warnings = append(warnings, rpcRequestLimitWarning(method, maxRequestBytes, "emulation.max_request_body_size", c.Emulation.MaxRequestBodySize))
	}
	return warnings
}

// rpcRequestLimitWarning returns the warning of a method request limit which is over the limit of a transport, named by its config key.
func rpcRequestLimitWarning(method string, maxRequestBytes int, key string, limit int) string {
	return fmt.Sprintf("rpc registry method %q: max_request_bytes %d exceeds %s (%d): a request of that size cannot arrive over this transport", method, maxRequestBytes, key, limit)
}
