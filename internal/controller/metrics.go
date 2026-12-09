package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/integrio-intropy/message-resender/internal/broker"
)

// Metrics holds Prometheus metrics for the message-resender controller.
type Metrics struct {
	host      string
	processed *prometheus.CounterVec
	succeeded *prometheus.CounterVec
	failed    *prometheus.CounterVec
	lastRun   *prometheus.GaugeVec
	duration  *prometheus.HistogramVec
	exhausted *prometheus.CounterVec
	left      *prometheus.GaugeVec
}

var labels = []string{"queue", "host"}

// NewMetrics creates and registers all message-resender metrics.
// host identifies the broker instance (e.g. "rabbit.example.com/production"
// for RabbitMQ or "mynamespace.servicebus.windows.net" for Azure Service Bus).
func NewMetrics(host string) *Metrics {
	m := &Metrics{
		host: host,
		processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_messages_processed_total",
			Help: "Total number of messages dequeued from a DLQ.",
		}, labels),
		succeeded: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_messages_succeeded_total",
			Help: "Total number of messages successfully republished to the origin queue.",
		}, labels),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_messages_failed_total",
			Help: "Total number of messages that failed to republish.",
		}, labels),
		lastRun: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "resend_last_run_timestamp_seconds",
			Help: "Unix timestamp of the last completed drain run per queue.",
		}, labels),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "resend_run_duration_seconds",
			Help:    "Duration of each DLQ drain run per queue.",
			Buckets: prometheus.DefBuckets,
		}, labels),
		exhausted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_messages_exhausted_total",
			Help: "Total number of messages that reached maxRetries and were parked or discarded.",
		}, []string{"queue", "host", "action"}),
		left: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "resend_exhausted_messages",
			Help: "Number of messages that reached maxRetries and were left in the DLQ in the last drain run.",
		}, labels),
	}

	metrics.Registry.MustRegister(
		m.processed,
		m.succeeded,
		m.failed,
		m.lastRun,
		m.duration,
		m.exhausted,
		m.left,
	)

	return m
}

// RecordDrain records all metrics for a completed drain run.
func (m *Metrics) RecordDrain(queue string, result broker.DrainResult, durationSeconds float64) {
	m.processed.WithLabelValues(queue, m.host).Add(float64(result.Processed))
	m.succeeded.WithLabelValues(queue, m.host).Add(float64(result.Succeeded))
	m.failed.WithLabelValues(queue, m.host).Add(float64(result.Failed))
	m.lastRun.WithLabelValues(queue, m.host).SetToCurrentTime()
	m.duration.WithLabelValues(queue, m.host).Observe(durationSeconds)
	if result.Parked > 0 {
		m.exhausted.WithLabelValues(queue, m.host, "park").Add(float64(result.Parked))
	}
	if result.Discarded > 0 {
		m.exhausted.WithLabelValues(queue, m.host, "discard").Add(float64(result.Discarded))
	}
	m.left.WithLabelValues(queue, m.host).Set(float64(result.Left()))
}
