package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ResendPolicySpec defines the desired state of ResendPolicy.
// +kubebuilder:validation:XValidation:rule="!has(self.retry) || !has(self.retry.parkingQueueName) || self.retry.parkingQueueName != self.queueName",message="retry.parkingQueueName must differ from queueName"
// +kubebuilder:validation:XValidation:rule="!has(self.retry) || !has(self.retry.parkingQueueName) || !has(self.dlqName) || self.retry.parkingQueueName != self.dlqName",message="retry.parkingQueueName must differ from dlqName"
type ResendPolicySpec struct {
	// queueName is the origin queue whose dead-letter queue should be drained.
	// +kubebuilder:validation:MinLength=1
	QueueName string `json:"queueName"`

	// dlqName overrides the operator-level dlqPrefix for this queue.
	// When omitted, the DLQ name is derived as <dlqPrefix><queueName>.
	// +optional
	DLQName string `json:"dlqName,omitempty"`

	// retry limits how many times a message is resent. When omitted, messages
	// are resent without limit.
	// +optional
	Retry *RetrySpec `json:"retry,omitempty"`
}

// ExhaustedAction is what happens to a message that has reached maxRetries.
// +kubebuilder:validation:Enum=Leave;Park;Discard
type ExhaustedAction string

const (
	// ExhaustedActionLeave leaves the message in the dead-letter queue.
	ExhaustedActionLeave ExhaustedAction = "Leave"
	// ExhaustedActionPark moves the message to parkingQueueName.
	ExhaustedActionPark ExhaustedAction = "Park"
	// ExhaustedActionDiscard removes the message from the dead-letter queue.
	ExhaustedActionDiscard ExhaustedAction = "Discard"
)

// RetrySpec limits how many times a message is resent.
//
// The resend count is the retrycount extension of a structured CloudEvent
// body. Messages that are not structured CloudEvents are resent without
// limit.
// +kubebuilder:validation:XValidation:rule="self.onExhausted == 'Park' ? has(self.parkingQueueName) : !has(self.parkingQueueName)",message="parkingQueueName is required when onExhausted is Park, and not allowed otherwise"
type RetrySpec struct {
	// maxRetries is the number of times a message is resent. A message whose
	// retrycount has reached maxRetries is exhausted and handled according
	// to onExhausted. 0 or omitted means no limit.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxRetries int32 `json:"maxRetries,omitempty"`

	// onExhausted is what happens to an exhausted message: Leave keeps it in
	// the dead-letter queue, Park moves it to parkingQueueName, and Discard
	// removes it.
	// +kubebuilder:default=Leave
	// +optional
	OnExhausted ExhaustedAction `json:"onExhausted,omitempty"`

	// parkingQueueName is the queue exhausted messages are moved to. It is
	// required when onExhausted is Park and must already exist.
	// +kubebuilder:validation:MinLength=1
	// +optional
	ParkingQueueName string `json:"parkingQueueName,omitempty"`
}

// QueueStats reports message counts from the last drain cycle.
type QueueStats struct {
	// processed is the total number of messages picked up from the DLQ.
	Processed int64 `json:"processed"`

	// succeeded is the number of messages republished successfully.
	Succeeded int64 `json:"succeeded"`

	// failed is the number of messages that could not be republished.
	Failed int64 `json:"failed"`

	// exhausted is the number of messages that had reached maxRetries and
	// were left, parked or discarded instead of republished.
	// +optional
	Exhausted int64 `json:"exhausted,omitempty"`
}

// ResendPolicyStatus defines the observed state of ResendPolicy.
type ResendPolicyStatus struct {
	// conditions represent the current state of the ResendPolicy.
	// Known condition types: "Ready".
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedGeneration is the most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// lastRunTime is the timestamp of the most recent completed drain cycle.
	// +optional
	LastRunTime *metav1.Time `json:"lastRunTime,omitempty"`

	// lastRunStats reports message counts from the most recent drain cycle.
	// +optional
	LastRunStats *QueueStats `json:"lastRunStats,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Queue",type=string,JSONPath=`.spec.queueName`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Last Run",type=date,JSONPath=`.status.lastRunTime`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ResendPolicy is the Schema for the resendpolicies API.
// It registers a single queue for periodic dead-letter draining
// across any supported message broker (RabbitMQ, Azure Service Bus).
type ResendPolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ResendPolicy
	// +required
	Spec ResendPolicySpec `json:"spec"`

	// status defines the observed state of ResendPolicy
	// +optional
	Status ResendPolicyStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ResendPolicyList contains a list of ResendPolicy
type ResendPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ResendPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ResendPolicy{}, &ResendPolicyList{})
		return nil
	})
}
