package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	messagingv1 "github.com/integrio-intropy/message-resender/api/v1"
	"github.com/integrio-intropy/message-resender/internal/broker"
)

// ResendPolicyReconciler reconciles a ResendPolicy object.
type ResendPolicyReconciler struct {
	client.Client
	Scheme              *runtime.Scheme
	Broker              broker.Broker
	DrainInterval       time.Duration
	MaxConcurrentDrains int
	Metrics             *Metrics
}

// +kubebuilder:rbac:groups=messaging.intropy.io,resources=resendpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=messaging.intropy.io,resources=resendpolicies/status,verbs=get;update;patch

const (
	conditionReady = "Ready"

	reasonDrainSucceeded = "DrainSucceeded"
	reasonDrainFailed    = "DrainFailed"
	reasonInvalidSpec    = "InvalidSpec"
)

// Reconcile drains the dead-letter queue for the given ResendPolicy and updates its status.
func (r *ResendPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var policy messagingv1.ResendPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// The CRD enforces the same rules, but an outdated CRD or a stored object
	// that predates them could still hold an invalid spec.
	if err := validateSpec(policy.Spec); err != nil {
		log.Error(err, "Invalid ResendPolicy spec")
		r.setInvalidSpec(ctx, &policy, err)
		// A spec change triggers a new reconcile.
		return ctrl.Result{}, nil
	}

	queueInfo := broker.QueueInfo{
		QueueName:   policy.Spec.QueueName,
		DLQOverride: policy.Spec.DLQName,
		Retry:       retryPolicy(policy.Spec.Retry),
	}

	runStart := time.Now()
	log.V(1).Info("starting drain", "queue", queueInfo.QueueName)

	result, drainErr := r.Broker.Drain(ctx, queueInfo, runStart)
	drainDuration := time.Since(runStart).Seconds()

	if r.Metrics != nil {
		r.Metrics.RecordDrain(queueInfo.QueueName, result, drainDuration)
	}

	// Always update status, even on error.
	now := metav1.Now()
	policy.Status.ObservedGeneration = policy.Generation
	policy.Status.LastRunTime = &now
	policy.Status.LastRunStats = &messagingv1.QueueStats{
		Processed: result.Processed,
		Succeeded: result.Succeeded,
		Failed:    result.Failed,
		Exhausted: result.Exhausted,
	}

	if errors.Is(drainErr, broker.ErrInvalidPolicy) {
		log.Error(drainErr, "Invalid ResendPolicy spec")
		r.setInvalidSpec(ctx, &policy, drainErr)
		return ctrl.Result{}, nil
	}

	if drainErr != nil {
		log.Error(drainErr, "drain failed", "queue", queueInfo.QueueName)
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionReady,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: policy.Generation,
			Reason:             reasonDrainFailed,
			Message:            drainErr.Error(),
		})
	} else {
		log.V(1).Info("drain completed",
			"queue", queueInfo.QueueName,
			"processed", result.Processed,
			"succeeded", result.Succeeded,
			"failed", result.Failed,
			"exhausted", result.Exhausted)
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionReady,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: policy.Generation,
			Reason:             reasonDrainSucceeded,
			Message: fmt.Sprintf("Processed %d messages (%d succeeded, %d failed, %d exhausted)",
				result.Processed, result.Succeeded, result.Failed, result.Exhausted),
		})
	}

	if err := r.Status().Update(ctx, &policy); err != nil {
		log.Error(err, "failed to update ResendPolicy status")
	}

	return ctrl.Result{RequeueAfter: r.DrainInterval}, nil
}

// setInvalidSpec sets Ready=False with reason InvalidSpec and updates the
// status.
func (r *ResendPolicyReconciler) setInvalidSpec(ctx context.Context, policy *messagingv1.ResendPolicy, err error) {
	policy.Status.ObservedGeneration = policy.Generation
	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type:               conditionReady,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: policy.Generation,
		Reason:             reasonInvalidSpec,
		Message:            err.Error(),
	})
	if err := r.Status().Update(ctx, policy); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to update ResendPolicy status")
	}
}

// validateSpec checks the rules the CRD also enforces through validation
// markers.
func validateSpec(spec messagingv1.ResendPolicySpec) error {
	retry := spec.Retry
	if retry == nil {
		return nil
	}
	if retry.MaxRetries < 0 {
		return fmt.Errorf("retry.maxRetries must not be negative, got %d", retry.MaxRetries)
	}
	switch retry.OnExhausted {
	case "", messagingv1.ExhaustedActionLeave, messagingv1.ExhaustedActionDiscard:
		if retry.ParkingQueueName != "" {
			return fmt.Errorf("retry.parkingQueueName is only allowed when onExhausted is Park")
		}
	case messagingv1.ExhaustedActionPark:
		if retry.ParkingQueueName == "" {
			return fmt.Errorf("retry.parkingQueueName is required when onExhausted is Park")
		}
		if retry.ParkingQueueName == spec.QueueName {
			return fmt.Errorf("retry.parkingQueueName must differ from queueName")
		}
		if retry.ParkingQueueName == spec.DLQName {
			return fmt.Errorf("retry.parkingQueueName must differ from dlqName")
		}
	default:
		return fmt.Errorf("retry.onExhausted must be Leave, Park or Discard, got %q", retry.OnExhausted)
	}
	return nil
}

// retryPolicy maps the API retry spec to the broker's retry policy. An
// omitted spec or onExhausted means no limit and Leave.
func retryPolicy(retry *messagingv1.RetrySpec) broker.RetryPolicy {
	if retry == nil {
		return broker.RetryPolicy{OnExhausted: broker.ExhaustedLeave}
	}
	policy := broker.RetryPolicy{
		MaxRetries:   retry.MaxRetries,
		OnExhausted:  broker.ExhaustedAction(retry.OnExhausted),
		ParkingQueue: retry.ParkingQueueName,
	}
	if policy.OnExhausted == "" {
		policy.OnExhausted = broker.ExhaustedLeave
	}
	return policy
}

// SetupWithManager sets up the controller with the Manager.
func (r *ResendPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&messagingv1.ResendPolicy{}).
		Named("resendpolicy").
		WithEventFilter(predicate.GenerationChangedPredicate{}).
		WithOptions(ctrlcontroller.Options{
			MaxConcurrentReconciles: r.MaxConcurrentDrains,
		}).
		Complete(r)
}
