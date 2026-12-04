// Package metadata carries request correlation values across transport
// boundaries without coupling application contracts to HTTP headers.
package metadata

import (
	"context"
	"strings"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type contextKey string

const (
	requestIDKey     contextKey = "ofm.request_id"
	correlationIDKey contextKey = "ofm.correlation_id"
	idempotencyKey   contextKey = "ofm.idempotency_key"
	testRunIDKey     contextKey = "ofm.test_run_id"
	testScenarioKey  contextKey = "ofm.test_scenario_id"
	faultProfileKey  contextKey = "ofm.fault_profile"
	faultTargetKey   contextKey = "ofm.fault_target"
	faultRateKey     contextKey = "ofm.fault_rate"
	faultTokenKey    contextKey = "ofm.fault_test_token"
	faultInjectedKey contextKey = "ofm.fault_injected"
)

// Values stores transport correlation metadata in a context.
type Values struct {
	RequestID      string
	CorrelationID  string
	IdempotencyKey string
	TestRunID      string
	TestScenarioID string
	FaultProfile   string
	FaultTarget    string
	FaultRate      string
	FaultTestToken string
}

// WithValues attaches correlation values to a context.
func WithValues(ctx context.Context, values Values) context.Context {
	// Fiber may reuse the backing bytes of values returned by c.Get after the
	// handler returns. Clone before retaining them in a context that can outlive
	// the request and be encoded by a long-lived gRPC HTTP/2 connection.
	ctx = context.WithValue(ctx, requestIDKey, strings.Clone(strings.TrimSpace(values.RequestID)))
	ctx = context.WithValue(ctx, correlationIDKey, strings.Clone(strings.TrimSpace(values.CorrelationID)))
	ctx = context.WithValue(ctx, idempotencyKey, strings.Clone(strings.TrimSpace(values.IdempotencyKey)))
	ctx = context.WithValue(ctx, testRunIDKey, strings.Clone(strings.TrimSpace(values.TestRunID)))
	ctx = context.WithValue(ctx, testScenarioKey, strings.Clone(strings.TrimSpace(values.TestScenarioID)))
	ctx = context.WithValue(ctx, faultProfileKey, strings.Clone(strings.TrimSpace(values.FaultProfile)))
	ctx = context.WithValue(ctx, faultTargetKey, strings.Clone(strings.TrimSpace(values.FaultTarget)))
	ctx = context.WithValue(ctx, faultRateKey, strings.Clone(strings.TrimSpace(values.FaultRate)))
	ctx = context.WithValue(ctx, faultTokenKey, strings.Clone(strings.TrimSpace(values.FaultTestToken)))
	return context.WithValue(ctx, faultInjectedKey, &atomic.Bool{})
}

// FromContext reads correlation values from a context.
func FromContext(ctx context.Context) Values {
	return Values{RequestID: value(ctx, requestIDKey), CorrelationID: value(ctx, correlationIDKey), IdempotencyKey: value(ctx, idempotencyKey), TestRunID: value(ctx, testRunIDKey), TestScenarioID: value(ctx, testScenarioKey), FaultProfile: value(ctx, faultProfileKey), FaultTarget: value(ctx, faultTargetKey), FaultRate: value(ctx, faultRateKey), FaultTestToken: value(ctx, faultTokenKey)}
}

// MarkFaultInjected marks this request context when a downstream response
// carries the synthetic-fault trailer.
func MarkFaultInjected(ctx context.Context) {
	if injected, ok := ctx.Value(faultInjectedKey).(*atomic.Bool); ok && injected != nil {
		injected.Store(true)
	}
}

// FaultInjected reports whether a downstream gRPC response was marked as a
// synthetic fault for this request.
func FaultInjected(ctx context.Context) bool {
	injected, ok := ctx.Value(faultInjectedKey).(*atomic.Bool)
	return ok && injected != nil && injected.Load()
}

// OutgoingHeaders returns correlation and W3C trace-context headers for
// asynchronous messages. Entity IDs and request-specific values are
// deliberately excluded to keep broker metadata low-cardinality.
func OutgoingHeaders(ctx context.Context) map[string]string {
	values := FromContext(ctx)
	result := make(map[string]string, 7)
	if values.RequestID != "" {
		result["x-request-id"] = values.RequestID
	}
	if values.CorrelationID != "" {
		result["x-correlation-id"] = values.CorrelationID
	}
	if values.IdempotencyKey != "" {
		result["idempotency-key"] = values.IdempotencyKey
	}
	if values.TestRunID != "" {
		result["x-test-run-id"] = values.TestRunID
	}
	if values.TestScenarioID != "" {
		result["x-test-scenario"] = values.TestScenarioID
	}
	carrier := propagation.MapCarrier(result)
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return result
}

func value(ctx context.Context, key contextKey) string {
	result, _ := ctx.Value(key).(string)
	return result
}

// UnaryClientInterceptor propagates correlation metadata to downstream gRPC
// services while preserving existing outgoing metadata.
func UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		values := FromContext(ctx)
		pairs := make([]string, 0, 14)
		if values.RequestID != "" {
			pairs = append(pairs, "x-request-id", values.RequestID)
		}
		if values.CorrelationID != "" {
			pairs = append(pairs, "x-correlation-id", values.CorrelationID)
		}
		if values.IdempotencyKey != "" {
			pairs = append(pairs, "idempotency-key", values.IdempotencyKey)
		}
		if values.TestRunID != "" {
			pairs = append(pairs, "x-test-run-id", values.TestRunID)
		}
		if values.TestScenarioID != "" {
			pairs = append(pairs, "x-test-scenario", values.TestScenarioID)
		}
		if values.FaultProfile != "" && values.FaultTarget != "" && values.FaultRate != "" && values.FaultTestToken != "" {
			pairs = append(pairs,
				"ofm-fault-profile", values.FaultProfile,
				"ofm-fault-target", values.FaultTarget,
				"ofm-fault-rate", values.FaultRate,
				"ofm-fault-test-token", values.FaultTestToken,
			)
		}
		if len(pairs) > 0 {
			ctx = metadata.AppendToOutgoingContext(ctx, pairs...)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// UnaryServerInterceptor extracts correlation metadata from incoming gRPC
// calls and makes it available to application and event-publishing layers.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		incoming, _ := metadata.FromIncomingContext(ctx)
		ctx = WithValues(ctx, Values{RequestID: first(incoming.Get("x-request-id")), CorrelationID: first(incoming.Get("x-correlation-id")), IdempotencyKey: first(incoming.Get("idempotency-key")), TestRunID: first(incoming.Get("x-test-run-id")), TestScenarioID: first(incoming.Get("x-test-scenario")), FaultProfile: first(incoming.Get("ofm-fault-profile")), FaultTarget: first(incoming.Get("ofm-fault-target")), FaultRate: first(incoming.Get("ofm-fault-rate")), FaultTestToken: first(incoming.Get("ofm-fault-test-token"))})
		return handler(ctx, req)
	}
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}
