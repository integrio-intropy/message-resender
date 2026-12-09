//go:build e2e
// +build e2e

package e2e

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("ResendPolicy drain", Ordered, func() {
	var rabbitPod string

	BeforeAll(func() {
		By("waiting for RabbitMQ to be ready")
		rabbitPod = waitForRabbitMQReady()
	})

	Context("happy path drain", func() {
		const (
			policyName = "orders-drain"
			originQueue = "orders"
			dlqQueue    = "dlq-orders"
		)

		BeforeEach(func() {
			By("declaring origin and DLQ queues")
			declareQueue(rabbitPod, originQueue)
			declareQueue(rabbitPod, dlqQueue)
		})

		AfterEach(func() {
			deleteResendPolicy(policyName, namespace)
			deleteQueue(rabbitPod, dlqQueue)
			deleteQueue(rabbitPod, originQueue)
		})

		It("should drain messages from DLQ to origin queue", func() {
			By("publishing 5 messages to the DLQ")
			publishMessages(rabbitPod, dlqQueue, 5)
			Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(5))

			By("applying a ResendPolicy for the origin queue")
			applyResendPolicy(policyName, namespace, originQueue)

			By("waiting for the ResendPolicy to become Ready")
			waitForResendPolicyReady(policyName, namespace)

			By("verifying messages were moved to the origin queue")
			Eventually(func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, originQueue)).To(Equal(5))
				g.Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(0))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
		})
	})

	Context("empty DLQ", func() {
		const (
			policyName  = "invoices-drain"
			originQueue = "invoices"
			dlqQueue    = "dlq-invoices"
		)

		BeforeEach(func() {
			By("declaring origin and empty DLQ queues")
			declareQueue(rabbitPod, originQueue)
			declareQueue(rabbitPod, dlqQueue)
		})

		AfterEach(func() {
			deleteResendPolicy(policyName, namespace)
			deleteQueue(rabbitPod, dlqQueue)
			deleteQueue(rabbitPod, originQueue)
		})

		It("should become Ready with zero processed messages", func() {
			By("applying a ResendPolicy for a queue with an empty DLQ")
			applyResendPolicy(policyName, namespace, originQueue)

			By("waiting for the ResendPolicy to become Ready")
			waitForResendPolicyReady(policyName, namespace)

			By("verifying lastRunStats shows zero processed")
			stats := getResendPolicyLastRunStats(policyName, namespace)
			Expect(stats.Processed).To(Equal(int64(0)))
		})
	})

	Context("status reports correct counts", func() {
		const (
			policyName  = "payments-drain"
			originQueue = "payments"
			dlqQueue    = "dlq-payments"
		)

		BeforeEach(func() {
			By("declaring origin and DLQ queues")
			declareQueue(rabbitPod, originQueue)
			declareQueue(rabbitPod, dlqQueue)
		})

		AfterEach(func() {
			deleteResendPolicy(policyName, namespace)
			deleteQueue(rabbitPod, dlqQueue)
			deleteQueue(rabbitPod, originQueue)
		})

		It("should report accurate lastRunStats after draining", func() {
			By("publishing 3 messages to the DLQ")
			publishMessages(rabbitPod, dlqQueue, 3)

			By("applying a ResendPolicy")
			applyResendPolicy(policyName, namespace, originQueue)

			By("waiting for the ResendPolicy to become Ready")
			waitForResendPolicyReady(policyName, namespace)

			By("verifying lastRunStats matches exactly")
			Eventually(func(g Gomega) {
				stats := getResendPolicyLastRunStats(policyName, namespace)
				g.Expect(stats.Processed).To(Equal(int64(3)))
				g.Expect(stats.Succeeded).To(Equal(int64(3)))
				g.Expect(stats.Failed).To(Equal(int64(0)))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
		})
	})

	Context("origin queue does not exist", func() {
		const (
			policyName  = "shipments-drain"
			originQueue = "shipments"
			dlqQueue    = "dlq-shipments"
		)

		BeforeEach(func() {
			By("declaring only the DLQ")
			declareQueue(rabbitPod, dlqQueue)
		})

		AfterEach(func() {
			deleteResendPolicy(policyName, namespace)
			deleteQueue(rabbitPod, dlqQueue)
		})

		It("should keep messages in the DLQ and report DrainFailed", func() {
			By("publishing 3 messages to the DLQ")
			publishMessages(rabbitPod, dlqQueue, 3)

			By("applying a ResendPolicy for the missing origin queue")
			applyResendPolicy(policyName, namespace, originQueue)

			By("waiting for the ResendPolicy to report DrainFailed")
			waitForResendPolicyCondition(policyName, namespace, "False", "DrainFailed")

			By("verifying no messages were lost")
			Consistently(func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(3))
			}, 15*time.Second, 3*time.Second).Should(Succeed())
		})
	})

	Context("origin queue rejects messages", func() {
		const (
			policyName  = "returns-drain"
			originQueue = "returns"
			dlqQueue    = "dlq-returns"
		)

		BeforeEach(func() {
			By("declaring an origin queue that holds one message and rejects the rest")
			declareQueueWithArgs(rabbitPod, originQueue, `{"x-max-length":1,"x-overflow":"reject-publish"}`)
			declareQueue(rabbitPod, dlqQueue)
		})

		AfterEach(func() {
			deleteResendPolicy(policyName, namespace)
			deleteQueue(rabbitPod, dlqQueue)
			deleteQueue(rabbitPod, originQueue)
		})

		It("should keep rejected messages in the DLQ and report DrainFailed", func() {
			By("publishing 3 messages to the DLQ")
			publishMessages(rabbitPod, dlqQueue, 3)

			By("applying a ResendPolicy")
			applyResendPolicy(policyName, namespace, originQueue)

			By("waiting for the ResendPolicy to report DrainFailed")
			waitForResendPolicyCondition(policyName, namespace, "False", "DrainFailed")

			By("verifying one message was moved and the rejected ones stayed in the DLQ")
			counts := func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, originQueue)).To(Equal(1))
				g.Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(2))
			}
			Eventually(counts, 30*time.Second, 2*time.Second).Should(Succeed())
			Consistently(counts, 15*time.Second, 3*time.Second).Should(Succeed())
		})
	})

	Context("retry limit", func() {
		const (
			policyName   = "refunds-drain"
			originQueue  = "refunds"
			dlqQueue     = "dlq-refunds"
			parkingQueue = "refunds.parked"
		)

		cloudEvent := func(retryCount int) string {
			return fmt.Sprintf(`{"specversion":"1.0","id":"evt-1","source":"e2e","type":"refund.created","retrycount":%d}`, retryCount)
		}

		BeforeEach(func() {
			By("declaring origin and DLQ queues")
			declareQueue(rabbitPod, originQueue)
			declareQueue(rabbitPod, dlqQueue)
		})

		AfterEach(func() {
			deleteResendPolicy(policyName, namespace)
			deleteQueue(rabbitPod, parkingQueue)
			deleteQueue(rabbitPod, dlqQueue)
			deleteQueue(rabbitPod, originQueue)
		})

		It("should mark the final resend with lastretry", func() {
			publishPayload(rabbitPod, dlqQueue, cloudEvent(1))
			applyResendPolicyWithRetry(policyName, namespace, originQueue, "    maxRetries: 2")

			Eventually(func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, originQueue)).To(Equal(1))
			}, 30*time.Second, 2*time.Second).Should(Succeed())

			event := peekCloudEvent(rabbitPod, originQueue)
			Expect(event["retrycount"]).To(BeEquivalentTo(2))
			Expect(event["lastretry"]).To(BeTrue())
		})

		It("should leave an exhausted message in the DLQ", func() {
			publishPayload(rabbitPod, dlqQueue, cloudEvent(2))
			applyResendPolicyWithRetry(policyName, namespace, originQueue, "    maxRetries: 2")

			waitForResendPolicyReady(policyName, namespace)
			Eventually(func(g Gomega) {
				g.Expect(getResendPolicyLastRunStats(policyName, namespace).Exhausted).To(Equal(int64(1)))
			}, 30*time.Second, 2*time.Second).Should(Succeed())

			Consistently(func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(1))
				g.Expect(getQueueMessageCount(rabbitPod, originQueue)).To(Equal(0))
			}, 15*time.Second, 3*time.Second).Should(Succeed())
		})

		It("should park an exhausted message unchanged", func() {
			declareQueue(rabbitPod, parkingQueue)
			publishPayload(rabbitPod, dlqQueue, cloudEvent(2))
			applyResendPolicyWithRetry(policyName, namespace, originQueue,
				"    maxRetries: 2\n    onExhausted: Park\n    parkingQueueName: "+parkingQueue)

			Eventually(func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, parkingQueue)).To(Equal(1))
				g.Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(0))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
			Expect(getQueueMessageCount(rabbitPod, originQueue)).To(Equal(0))

			event := peekCloudEvent(rabbitPod, parkingQueue)
			Expect(event["retrycount"]).To(BeEquivalentTo(2))
			Expect(event).NotTo(HaveKey("lastretry"))
		})

		It("should keep an exhausted message in the DLQ when the parking queue is missing", func() {
			publishPayload(rabbitPod, dlqQueue, cloudEvent(2))
			applyResendPolicyWithRetry(policyName, namespace, originQueue,
				"    maxRetries: 2\n    onExhausted: Park\n    parkingQueueName: "+parkingQueue)

			waitForResendPolicyCondition(policyName, namespace, "False", "DrainFailed")
			Consistently(func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(1))
			}, 15*time.Second, 3*time.Second).Should(Succeed())
		})

		It("should discard an exhausted message", func() {
			publishPayload(rabbitPod, dlqQueue, cloudEvent(2))
			applyResendPolicyWithRetry(policyName, namespace, originQueue,
				"    maxRetries: 2\n    onExhausted: Discard")

			Eventually(func(g Gomega) {
				g.Expect(getQueueMessageCount(rabbitPod, dlqQueue)).To(Equal(0))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
			Expect(getQueueMessageCount(rabbitPod, originQueue)).To(Equal(0))
		})
	})
})
