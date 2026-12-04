package metrics

import (
	"context"
	"testing"
	"time"

	requestmetadata "github.com/ofm-microservices/ofm-common/pkg/observability/metadata"
	"github.com/ofm-microservices/ofm-common/pkg/resilience"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestGRPCInterceptors(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "gRPC interceptor suite")
}

var _ = Describe("ResilientUnaryClientInterceptor", func() {
	It("returns a server-marked direct synthetic fault for gateway fallback", func() {
		ctx := requestmetadata.WithValues(context.Background(), requestmetadata.Values{})
		attempts := 0
		invoker := func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
			attempts++
			for _, option := range opts {
				if trailerOption, ok := option.(grpc.TrailerCallOption); ok {
					*trailerOption.TrailerAddr = metadata.Pairs("ofm-fault-origin", "direct")
				}
			}
			return status.Error(codes.Unavailable, syntheticFaultMessagePrefix+" direct: mixed")
		}
		interceptor := ResilientUnaryClientInterceptor(resilience.BreakerConfig{CallTimeout: time.Second})

		err := interceptor(ctx, "/ofm.test.Service/Call", &emptypb.Empty{}, &emptypb.Empty{}, nil, invoker)

		Expect(IsSyntheticFault(err)).To(BeTrue())
		Expect(attempts).To(Equal(1))
		Expect(requestmetadata.FaultInjected(ctx)).To(BeTrue())
	})

	It("does not retry a nested synthetic fault that may follow partial work", func() {
		ctx := requestmetadata.WithValues(context.Background(), requestmetadata.Values{})
		attempts := 0
		invoker := func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
			attempts++
			for _, option := range opts {
				if trailerOption, ok := option.(grpc.TrailerCallOption); ok {
					*trailerOption.TrailerAddr = metadata.Pairs("ofm-fault-origin", "nested")
				}
			}
			return status.Error(codes.Unavailable, syntheticFaultMessagePrefix+" nested: mixed")
		}
		interceptor := ResilientUnaryClientInterceptor(resilience.BreakerConfig{CallTimeout: time.Second})

		err := interceptor(ctx, "/ofm.test.Service/Call", &emptypb.Empty{}, &emptypb.Empty{}, nil, invoker)

		Expect(IsSyntheticFault(err)).To(BeTrue())
		Expect(attempts).To(Equal(1))
		Expect(requestmetadata.FaultInjected(ctx)).To(BeTrue())
	})

	It("does not let synthetic faults open the dependency circuit", func() {
		ctx := requestmetadata.WithValues(context.Background(), requestmetadata.Values{})
		interceptor := ResilientUnaryClientInterceptor(resilience.BreakerConfig{FailureThreshold: 1, CallTimeout: time.Second})
		faultInvoker := func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
			for _, option := range opts {
				if trailerOption, ok := option.(grpc.TrailerCallOption); ok {
					*trailerOption.TrailerAddr = metadata.Pairs("ofm-fault-origin", "direct")
				}
			}
			return status.Error(codes.Unavailable, syntheticFaultMessagePrefix+" direct: mixed")
		}
		_ = interceptor(ctx, "/ofm.test.Service/Call", &emptypb.Empty{}, &emptypb.Empty{}, nil, faultInvoker)

		err := interceptor(context.Background(), "/ofm.test.Service/Call", &emptypb.Empty{}, &emptypb.Empty{}, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return nil })

		Expect(err).NotTo(HaveOccurred())
	})
})
