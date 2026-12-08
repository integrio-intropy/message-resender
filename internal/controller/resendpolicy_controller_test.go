package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	messagingv1 "github.com/integrio-intropy/message-resender/api/v1"
	"github.com/integrio-intropy/message-resender/internal/broker"
)

const (
	testNamespace    = "default"
	testQueue        = "orders"
	testDLQ          = "orders.dead"
	testParkingQueue = "orders.parked"
)

// fakeBroker implements broker.Broker for testing.
type fakeBroker struct {
	result broker.DrainResult
	err    error
	calls  int
	queue  broker.QueueInfo
}

func (f *fakeBroker) Drain(_ context.Context, queue broker.QueueInfo, _ time.Time) (broker.DrainResult, error) {
	f.calls++
	f.queue = queue
	return f.result, f.err
}

func (f *fakeBroker) Close() error { return nil }

var _ = Describe("ResendPolicy Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: testNamespace,
		}
		resendpolicy := &messagingv1.ResendPolicy{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind ResendPolicy")
			err := k8sClient.Get(ctx, typeNamespacedName, resendpolicy)
			if err != nil && errors.IsNotFound(err) {
				resource := &messagingv1.ResendPolicy{
					Name:      resourceName,
					Namespace: testNamespace,
					Spec: messagingv1.ResendPolicySpec{
						QueueName: "test-queue",
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &messagingv1.ResendPolicy{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance ResendPolicy")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})

		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &ResendPolicyReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
				Broker: &fakeBroker{
					result: broker.DrainResult{Processed: 3, Succeeded: 3},
				},
				DrainInterval:       5 * time.Minute,
				MaxConcurrentDrains: 10,
			}

			result, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

			By("Checking status was updated")
			var updated messagingv1.ResendPolicy
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			Expect(updated.Status.LastRunTime).NotTo(BeNil())
			Expect(updated.Status.LastRunStats).NotTo(BeNil())
			Expect(updated.Status.LastRunStats.Processed).To(Equal(int64(3)))
			Expect(updated.Status.LastRunStats.Succeeded).To(Equal(int64(3)))
			Expect(updated.Status.Conditions).To(HaveLen(1))
			Expect(updated.Status.Conditions[0].Type).To(Equal("Ready"))
			Expect(updated.Status.Conditions[0].Status).To(Equal(metav1.ConditionTrue))
		})

		It("should set Ready=False on drain error", func() {
			controllerReconciler := &ResendPolicyReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
				Broker: &fakeBroker{
					err: context.DeadlineExceeded,
				},
				DrainInterval:       5 * time.Minute,
				MaxConcurrentDrains: 10,
			}

			result, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

			var updated messagingv1.ResendPolicy
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			Expect(updated.Status.Conditions).To(HaveLen(1))
			Expect(updated.Status.Conditions[0].Type).To(Equal("Ready"))
			Expect(updated.Status.Conditions[0].Status).To(Equal(metav1.ConditionFalse))
			Expect(updated.Status.Conditions[0].Reason).To(Equal("DrainFailed"))
		})
	})

	Context("When the ResendPolicy has a retry spec", func() {
		const resourceName = "retry-resource"

		ctx := context.Background()
		typeNamespacedName := types.NamespacedName{Name: resourceName, Namespace: testNamespace}

		newPolicy := func(retry *messagingv1.RetrySpec) *messagingv1.ResendPolicy {
			return &messagingv1.ResendPolicy{
				Name: resourceName, Namespace: testNamespace,
				Spec: messagingv1.ResendPolicySpec{
					QueueName: testQueue,
					DLQName:   testDLQ,
					Retry:     retry,
				},
			}
		}

		reconcileWith := func(b *fakeBroker) (reconcile.Result, messagingv1.ResendPolicy) {
			r := &ResendPolicyReconciler{
				Client:        k8sClient,
				Scheme:        k8sClient.Scheme(),
				Broker:        b,
				DrainInterval: 5 * time.Minute,
			}
			result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			var updated messagingv1.ResendPolicy
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			return result, updated
		}

		AfterEach(func() {
			policy := &messagingv1.ResendPolicy{}
			if err := k8sClient.Get(ctx, typeNamespacedName, policy); err == nil {
				Expect(k8sClient.Delete(ctx, policy)).To(Succeed())
			}
		})

		It("should default onExhausted to Leave", func() {
			Expect(k8sClient.Create(ctx, newPolicy(&messagingv1.RetrySpec{MaxRetries: 3}))).To(Succeed())

			var created messagingv1.ResendPolicy
			Expect(k8sClient.Get(ctx, typeNamespacedName, &created)).To(Succeed())
			Expect(created.Spec.Retry.OnExhausted).To(Equal(messagingv1.ExhaustedActionLeave))
		})

		It("should pass the retry policy to the broker and report exhausted messages", func() {
			Expect(k8sClient.Create(ctx, newPolicy(&messagingv1.RetrySpec{
				MaxRetries:       3,
				OnExhausted:      messagingv1.ExhaustedActionPark,
				ParkingQueueName: testParkingQueue,
			}))).To(Succeed())

			b := &fakeBroker{result: broker.DrainResult{Processed: 2, Succeeded: 1, Exhausted: 1, Parked: 1}}
			_, updated := reconcileWith(b)

			Expect(b.queue.Retry).To(Equal(broker.RetryPolicy{
				MaxRetries:   3,
				OnExhausted:  broker.ExhaustedPark,
				ParkingQueue: testParkingQueue,
			}))
			Expect(updated.Status.LastRunStats.Exhausted).To(Equal(int64(1)))
			Expect(updated.Status.Conditions[0].Message).To(ContainSubstring("1 exhausted"))
		})

		It("should resend without limit when retry is omitted", func() {
			Expect(k8sClient.Create(ctx, newPolicy(nil))).To(Succeed())

			b := &fakeBroker{}
			reconcileWith(b)

			Expect(b.queue.Retry).To(Equal(broker.RetryPolicy{OnExhausted: broker.ExhaustedLeave}))
		})

		It("should report InvalidSpec without requeueing when the broker rejects the policy", func() {
			Expect(k8sClient.Create(ctx, newPolicy(&messagingv1.RetrySpec{
				MaxRetries:       3,
				OnExhausted:      messagingv1.ExhaustedActionPark,
				ParkingQueueName: "dlq-orders",
			}))).To(Succeed())

			b := &fakeBroker{err: fmt.Errorf("%w: parking queue dlq-orders is the DLQ", broker.ErrInvalidPolicy)}
			result, updated := reconcileWith(b)

			Expect(result.RequeueAfter).To(BeZero())
			Expect(updated.Status.Conditions[0].Status).To(Equal(metav1.ConditionFalse))
			Expect(updated.Status.Conditions[0].Reason).To(Equal("InvalidSpec"))
		})

		DescribeTable("should reject invalid retry specs in the API",
			func(retry messagingv1.RetrySpec, message string) {
				err := k8sClient.Create(ctx, newPolicy(&retry))
				Expect(errors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
				Expect(err.Error()).To(ContainSubstring(message))
			},
			Entry("Park without parkingQueueName",
				messagingv1.RetrySpec{MaxRetries: 3, OnExhausted: messagingv1.ExhaustedActionPark},
				"parkingQueueName is required when onExhausted is Park"),
			Entry("parkingQueueName without Park",
				messagingv1.RetrySpec{MaxRetries: 3, OnExhausted: messagingv1.ExhaustedActionDiscard, ParkingQueueName: testParkingQueue},
				"parkingQueueName is required when onExhausted is Park"),
			Entry("parkingQueueName equal to queueName",
				messagingv1.RetrySpec{MaxRetries: 3, OnExhausted: messagingv1.ExhaustedActionPark, ParkingQueueName: testQueue},
				"retry.parkingQueueName must differ from queueName"),
			Entry("parkingQueueName equal to dlqName",
				messagingv1.RetrySpec{MaxRetries: 3, OnExhausted: messagingv1.ExhaustedActionPark, ParkingQueueName: testDLQ},
				"retry.parkingQueueName must differ from dlqName"),
			Entry("negative maxRetries",
				messagingv1.RetrySpec{MaxRetries: -1},
				"spec.retry.maxRetries"),
			Entry("unknown onExhausted",
				messagingv1.RetrySpec{MaxRetries: 3, OnExhausted: "Retry"},
				"spec.retry.onExhausted"),
		)
	})

	DescribeTable("validateSpec",
		func(spec messagingv1.ResendPolicySpec, wantErr string) {
			err := validateSpec(spec)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				return
			}
			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		Entry("no retry", messagingv1.ResendPolicySpec{QueueName: testQueue}, ""),
		Entry("maxRetries 0 with Park", messagingv1.ResendPolicySpec{QueueName: testQueue, Retry: &messagingv1.RetrySpec{
			OnExhausted: messagingv1.ExhaustedActionPark, ParkingQueueName: testParkingQueue}}, ""),
		Entry("onExhausted omitted", messagingv1.ResendPolicySpec{QueueName: testQueue, Retry: &messagingv1.RetrySpec{MaxRetries: 3}}, ""),
		Entry("negative maxRetries", messagingv1.ResendPolicySpec{QueueName: testQueue, Retry: &messagingv1.RetrySpec{MaxRetries: -1}},
			"must not be negative"),
		Entry("Park without parkingQueueName", messagingv1.ResendPolicySpec{QueueName: testQueue, Retry: &messagingv1.RetrySpec{
			OnExhausted: messagingv1.ExhaustedActionPark}}, "required when onExhausted is Park"),
		Entry("parkingQueueName with Leave", messagingv1.ResendPolicySpec{QueueName: testQueue, Retry: &messagingv1.RetrySpec{
			OnExhausted: messagingv1.ExhaustedActionLeave, ParkingQueueName: testParkingQueue}}, "only allowed when onExhausted is Park"),
		Entry("parking into queueName", messagingv1.ResendPolicySpec{QueueName: testQueue, Retry: &messagingv1.RetrySpec{
			OnExhausted: messagingv1.ExhaustedActionPark, ParkingQueueName: testQueue}}, "must differ from queueName"),
		Entry("parking into dlqName", messagingv1.ResendPolicySpec{QueueName: testQueue, DLQName: testDLQ, Retry: &messagingv1.RetrySpec{
			OnExhausted: messagingv1.ExhaustedActionPark, ParkingQueueName: testDLQ}}, "must differ from dlqName"),
		Entry("unknown onExhausted", messagingv1.ResendPolicySpec{QueueName: testQueue, Retry: &messagingv1.RetrySpec{
			OnExhausted: "Retry"}}, "must be Leave, Park or Discard"),
	)
})
