package metrics

import (
	"context"
	"math/rand/v2"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	requestmetadata "github.com/ofm-microservices/ofm-common/pkg/observability/metadata"
	"github.com/ofm-microservices/ofm-common/pkg/resilience"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// UnaryServerInterceptor records low-cardinality metrics for gRPC server calls.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return requestmetadata.UnaryServerInterceptor()(ctx, req, info, func(metadataCtx context.Context, metadataReq any) (any, error) {
			if injected, err := injectSyntheticFault(metadataCtx, info.FullMethod); injected {
				return nil, err
			}
			started := time.Now()
			resp, err := handler(metadataCtx, metadataReq)
			service, method := splitFullMethod(info.FullMethod)
			if requestmetadata.FaultInjected(metadataCtx) {
				_ = grpc.SetTrailer(metadataCtx, metadata.Pairs("ofm-fault-injected", "true", "ofm-fault-origin", "nested"))
			}
			if !IsSyntheticFault(err) && !requestmetadata.FaultInjected(metadataCtx) {
				Global().ObserveGRPCServer(service, method, status.Code(err).String(), time.Since(started))
			}
			return resp, err
		})
	}
}

// UnaryClientInterceptor records low-cardinality metrics for outbound gRPC calls.
func UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return ResilientUnaryClientInterceptor(resilience.BreakerConfigFromEnv())
}

// ResilientUnaryClientInterceptor records metrics and protects one outbound
// gRPC connection with a circuit breaker and per-call timeout.
func ResilientUnaryClientInterceptor(config resilience.BreakerConfig) grpc.UnaryClientInterceptor {
	breaker := resilience.NewBreaker(config)
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		started := time.Now()
		faultObserved := false
		err := breaker.DoClassified(ctx, func(callCtx context.Context) error {
			callErr := requestmetadata.UnaryClientInterceptor()(callCtx, method, req, reply, cc, invoker, opts...)
			faultObserved = IsSyntheticFault(callErr)
			return callErr
		}, func(callErr error) bool {
			return !IsSyntheticFault(callErr) && resilience.IsTransientDependencyError(callErr)
		})
		if faultObserved {
			requestmetadata.MarkFaultInjected(ctx)
		}
		service, name := splitFullMethod(method)
		if !faultObserved {
			Global().ObserveGRPCClient(service, name, status.Code(err).String(), time.Since(started))
		}
		Global().ObserveCircuitBreaker(service, string(breaker.State()))
		return err
	}
}

const syntheticFaultMessagePrefix = "OFM_SYNTHETIC_FAULT:"

// IsSyntheticFault identifies a marked test fault so transport metrics and
// circuit-breaker health metrics do not classify it as an ordinary outage.
func IsSyntheticFault(err error) bool {
	return err != nil && strings.HasPrefix(status.Convert(err).Message(), syntheticFaultMessagePrefix)
}

// IsDirectSyntheticFault identifies a synthetic fault injected before the
// server handler ran, which distinguishes it from a nested fault after partial work.
func IsDirectSyntheticFault(err error, trailer metadata.MD) bool {
	if !IsSyntheticFault(err) {
		return false
	}
	origins := trailer.Get("ofm-fault-origin")
	return len(origins) > 0 && strings.EqualFold(origins[0], "direct")
}

func injectSyntheticFault(ctx context.Context, fullMethod string) (bool, error) {
	enabled, enabledErr := strconv.ParseBool(os.Getenv("FAULT_INJECTION_ENABLED"))
	if enabledErr != nil || !enabled {
		return false, nil
	}
	environment := strings.ToLower(strings.TrimSpace(os.Getenv("APP_ENV")))
	if environment == "prod" || environment == "production" {
		return false, nil
	}
	if os.Getenv("FAULT_INJECTION_TEST_TOKEN") == "" {
		return false, nil
	}
	incoming, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false, nil
	}
	values := incoming.Get("ofm-fault-test-token")
	if len(values) == 0 || values[0] != os.Getenv("FAULT_INJECTION_TEST_TOKEN") {
		return false, nil
	}
	profiles := incoming.Get("ofm-fault-profile")
	targets := incoming.Get("ofm-fault-target")
	rates := incoming.Get("ofm-fault-rate")
	if len(profiles) == 0 || len(targets) == 0 || len(rates) == 0 {
		return false, nil
	}
	dependency, method := faultServiceName(fullMethod)
	if !faultTargetMatches(targets[0], dependency) {
		return false, nil
	}
	rate, err := strconv.ParseFloat(rates[0], 64)
	if err != nil || rate <= 0 {
		return false, nil
	}
	if rate > 1 {
		rate /= 100
	}
	if rate > 1 {
		rate = 1
	}
	if rand.Float64() >= rate {
		return false, nil
	}
	profile := strings.ToLower(strings.TrimSpace(profiles[0]))
	if profile == "none" || profile == "" {
		return false, nil
	}
	if profile == "delay" {
		delayValues := incoming.Get("ofm-fault-delay")
		delayValue := os.Getenv("FAULT_INJECTION_DELAY")
		if len(delayValues) > 0 {
			delayValue = delayValues[0]
		}
		if delay, parseErr := time.ParseDuration(delayValue); parseErr == nil && delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return true, ctx.Err()
			case <-timer.C:
			}
		}
		return false, nil
	}
	_ = grpc.SetTrailer(ctx, metadata.Pairs("ofm-fault-injected", "true", "ofm-fault-origin", "direct"))
	Global().IncFaultInjected(dependency, method, profile)
	code := codes.Unavailable
	if profile == "status_500" {
		code = codes.Internal
	} else if profile == "timeout" {
		code = codes.DeadlineExceeded
	}
	return true, status.Error(code, syntheticFaultMessagePrefix+" direct: "+profile)
}

func faultServiceName(fullMethod string) (string, string) {
	service, method := splitFullMethod(fullMethod)
	name := strings.ToLower(strings.ReplaceAll(service, ".", ""))
	switch {
	case strings.Contains(name, "registration"):
		return "registration-saga-service", method
	case strings.Contains(name, "auth"):
		return "auth-service", method
	case strings.Contains(name, "gig"):
		return "gig-service", method
	case strings.Contains(name, "ordersaga"):
		return "order-saga-service", method
	case strings.Contains(name, "order"):
		return "order-service", method
	case strings.Contains(name, "chat"):
		return "chat-service", method
	case strings.Contains(name, "payment"):
		return "payment-service", method
	case strings.Contains(name, "user"):
		return "user-service", method
	case strings.Contains(name, "review"):
		return "review-service", method
	case strings.Contains(name, "search"):
		return "search-service", method
	default:
		return service, method
	}
}

func faultTargetMatches(target, dependency string) bool {
	target = strings.ToLower(strings.TrimSpace(target))
	if target == "*" {
		return true
	}
	return target == dependency || strings.TrimSuffix(target, "-service") == strings.TrimSuffix(dependency, "-service")
}

func splitFullMethod(fullMethod string) (string, string) {
	service := strings.TrimPrefix(path.Dir(fullMethod), "/")
	method := path.Base(fullMethod)
	if service == "." {
		service = "unknown"
	}
	return service, method
}
