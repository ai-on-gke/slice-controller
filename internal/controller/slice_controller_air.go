/*
Copyright 2026 Google LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	previewcompute "google.golang.org/api/compute/v1.preview"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	slicev1beta1 "slice-controller/api/v1beta1"
	"slice-controller/internal/action"
	"slice-controller/internal/util"
)

const (
	airDeleteInitialPollInterval = 2 * time.Second
	airDeleteMaxPollInterval     = 30 * time.Second
)

// airDeletionWatchInterval is how often an in-flight AIR insert checks whether the Slice is being deleted.
var airDeletionWatchInterval = time.Second

// handleAirSliceFormation handles the formation and node labeling of an AIR-backed Slice (sub-slice or super-slice).
func (r *SliceReconciler) handleAirSliceFormation(ctx context.Context, slice *slicev1beta1.Slice) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	reason := util.FindStateCondition(slice)
	isReady := reason == string(util.AIRStateActive) ||
		reason == string(util.AIRStateActiveDegraded) ||
		reason == util.DynamicSliceActive

	if !isReady {
		if reason == string(util.AIRStateActivating) || reason == util.DynamicSliceActivating {
			log.Info("Waiting for AcceleratorInterconnect to become Active...", "CurrentState", reason)
			return ctrl.Result{}, nil
		}

		// With AIR support disabled, existing AIR Slices are still managed (health, labels, deletion), but no
		// new AcceleratorInterconnect is created (e.g. a Slice that requested the AIR backend directly, or a
		// retry / 0->N reactivation of an AIR Slice after the flag was turned off).
		if !r.UseAcceleratorInterconnectResource {
			return r.rejectAirFormationWhenDisabled(ctx, slice)
		}

		zone, interconnectName, err := r.prepareAirSliceForInsert(ctx, slice, reason)
		if err != nil {
			return ctrl.Result{}, err
		}

		// The AIR insert operation stays RUNNING until hardware formation completes (30-60s), so surface
		// ACTIVATING on the Slice before waiting on it instead of leaving it at SliceNotCreated.
		if err := r.markAirSliceActivating(ctx, slice); err != nil {
			return ctrl.Result{}, err
		}

		deleted, formErr := r.executeAirInsert(ctx, slice)
		if deleted {
			return r.handOverAirFormationToDeletion(ctx, slice)
		}
		return r.completeAirSliceFormation(ctx, slice, zone, interconnectName, formErr)
	}

	return r.labelActiveAirSliceNodes(ctx, slice)
}

// rejectAirFormationWhenDisabled marks an AIR Slice that would need a new AcceleratorInterconnect as
// SliceCreationFailed while --use-accelerator-interconnect-resource is disabled. It is not retried.
func (r *SliceReconciler) rejectAirFormationWhenDisabled(ctx context.Context, slice *slicev1beta1.Slice) (ctrl.Result, error) {
	msg := fmt.Sprintf("%s: AIR backend is disabled (--use-accelerator-interconnect-resource=false); not creating a new AcceleratorInterconnect", util.PreflightCheckError)
	ctrl.LoggerFrom(ctx).Info("Rejecting AIR slice formation because AIR support is disabled")
	if _, err := util.PatchSliceCondition(
		ctx, r.Client, slice, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse,
		util.SliceCreationFailed, msg, r.MetricsExporter,
	); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// markAirSliceActivating sets the Slice condition to ACTIVATING right before the first AIR insert is issued.
// Retries from SliceCreationFailed keep their condition: flipping SliceCreationFailed -> ACTIVATING ->
// SliceCreationFailed would be a Reason change that passes the update predicate and re-enqueues the Slice
// immediately, bypassing the workqueue's exponential retry backoff (as for sub-slices, the retry backoff
// must stay in control).
func (r *SliceReconciler) markAirSliceActivating(ctx context.Context, slice *slicev1beta1.Slice) error {
	if reason := util.FindStateCondition(slice); reason != "" && reason != util.SliceNotCreated {
		return nil
	}
	if _, err := util.PatchSliceCondition(
		ctx, r.Client, slice, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown,
		string(util.AIRStateActivating), util.SliceFormationInProgress, r.MetricsExporter,
	); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Failed to patch AIR slice condition to ACTIVATING before insert")
		return err
	}
	return nil
}

// executeAirInsert runs the AIR form action. While the insert operation is being waited on, the Slice is
// watched for deletion; if a deletion is requested the wait is cancelled so the deletion is handled
// immediately instead of after the insert operation completes. It returns the action error and whether
// the Slice was deleted during the insert.
func (r *SliceReconciler) executeAirInsert(ctx context.Context, slice *slicev1beta1.Slice) (bool, error) {
	formCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	deleted := r.watchSliceDeletion(formCtx, client.ObjectKeyFromObject(slice), cancel)
	formAction := action.NewFormAirSliceAction(r.GCEHelper, r.ProjectNumber, r.ClusterHash)
	formErr := r.SliceEngine.Execute(formCtx, r.Client, slice, formAction)
	cancel()
	return deleted.Load() || r.isSliceDeletionRequested(ctx, slice), formErr
}

// watchSliceDeletion polls the Slice until ctx is done and cancels the form context once the Slice
// has a deletionTimestamp (or is gone).
func (r *SliceReconciler) watchSliceDeletion(ctx context.Context, key client.ObjectKey, cancel context.CancelFunc) *atomic.Bool {
	deleted := &atomic.Bool{}
	go func() {
		ticker := time.NewTicker(airDeletionWatchInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				current := &slicev1beta1.Slice{}
				err := r.Client.Get(ctx, key, current)
				if (err != nil && apierrors.IsNotFound(err)) || (err == nil && !current.DeletionTimestamp.IsZero()) {
					deleted.Store(true)
					cancel()
					return
				}
			}
		}
	}()
	return deleted
}

// isSliceDeletionRequested re-reads the Slice and reports whether it is being deleted (or is gone).
func (r *SliceReconciler) isSliceDeletionRequested(ctx context.Context, slice *slicev1beta1.Slice) bool {
	current := &slicev1beta1.Slice{}
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(slice), current); err != nil {
		return apierrors.IsNotFound(err)
	}
	return !current.DeletionTimestamp.IsZero()
}

// handOverAirFormationToDeletion stops formation for a Slice that was deleted while its insert was in
// flight: no nodes are labeled and the deletion reconcile deletes whatever AcceleratorInterconnect exists.
func (r *SliceReconciler) handOverAirFormationToDeletion(ctx context.Context, slice *slicev1beta1.Slice) (ctrl.Result, error) {
	ctrl.LoggerFrom(ctx).Info("AIR slice deletion requested during insert; handing over to deletion")
	if err := r.persistAirFormationAnnotations(ctx, slice); err != nil && !apierrors.IsNotFound(err) {
		ctrl.LoggerFrom(ctx).Error(err, "Failed to persist AIR formation annotations before deletion")
	}
	return ctrl.Result{Requeue: true}, nil
}

// completeAirSliceFormation derives the Slice condition from the insert result and the real-time
// AcceleratorInterconnect, and labels nodes once it is ACTIVE.
func (r *SliceReconciler) completeAirSliceFormation(
	ctx context.Context,
	slice *slicev1beta1.Slice,
	zone, interconnectName string,
	formErr error,
) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	// As in sub-slice formation, a failed insert operation goes through the retry-attempt/backoff path.
	// A timeout while waiting on the insert operation only means hardware formation is still in progress,
	// so fall through and decide the state from the real-time AcceleratorInterconnect below.
	var timeoutErr *util.TimeoutError
	if formErr != nil && !errors.As(formErr, &timeoutErr) {
		return ctrl.Result{}, r.handleSubsliceActionError(ctx, slice, formErr)
	}
	if formErr != nil {
		log.Info("Timed out waiting on AcceleratorInterconnect insert operation; checking real-time state", "error", formErr)
	}

	if persistErr := r.persistAirFormationAnnotations(ctx, slice); persistErr != nil {
		log.Error(persistErr, "Failed to persist AIR formation annotations")
		return ctrl.Result{}, persistErr
	}

	// Re-fetch the real-time AcceleratorInterconnect after the insert (as sub-slice formation re-fetches
	// the partition topology from GCE) and derive the Slice condition from it.
	air, err := r.GCEHelper.GetAcceleratorInterconnect(ctx, r.ProjectNumber, zone, interconnectName)
	if err != nil {
		log.Error(err, "Failed to get real-time AcceleratorInterconnect after AIR slice formation")
		return ctrl.Result{}, err
	}
	realTimeState, status, message, validationErr := r.airRealTimeState(ctx, slice, zone, air)

	if air != nil {
		partitionIDs := append([]string{}, slice.Spec.PartitionIds...)
		if err := r.RelationalCache.AddSlice(slice.Name, partitionIDs, slice.Spec.Topology); err != nil {
			log.Error(err, "Failed to add AIR slice to relational cache after formation")
			return ctrl.Result{}, err
		}
	}

	// A deletion that raced with the end of the insert must not flip the Slice to ACTIVE or label nodes.
	if r.isSliceDeletionRequested(ctx, slice) {
		return r.handOverAirFormationToDeletion(ctx, slice)
	}

	if _, err := util.PatchSliceCondition(
		ctx,
		r.Client,
		slice,
		slicev1beta1.SliceStateConditionType,
		status,
		realTimeState,
		message,
		r.MetricsExporter,
	); err != nil {
		log.Error(err, "Failed to patch AIR slice condition after formation")
		return ctrl.Result{}, err
	}
	if validationErr != nil {
		log.Error(validationErr, "AIR slice formation failed; unexpected real-time AcceleratorInterconnect state")
		return ctrl.Result{}, nil
	}
	if realTimeState == string(util.AIRStateActive) || realTimeState == string(util.AIRStateActiveDegraded) {
		return r.labelActiveAirSliceNodes(ctx, slice)
	}
	return ctrl.Result{}, nil
}

// prepareAirSliceForInsert resolves the GCE zone and interconnect name for an AIR slice and stamps them
// (plus the async-retry bookkeeping and ObservedGeneration) on the Slice before the insert is issued.
func (r *SliceReconciler) prepareAirSliceForInsert(
	ctx context.Context,
	slice *slicev1beta1.Slice,
	reason string,
) (string, string, error) {
	log := ctrl.LoggerFrom(ctx)
	zone, err := action.ResolveSliceZone(r.RelationalCache, slice)
	if err != nil {
		log.Error(err, "Failed to resolve GCE zone for AIR slice before creation")
		return "", "", err
	}
	interconnectName := ""
	if slice.Annotations != nil {
		interconnectName = slice.Annotations[util.AIRInterconnectNameAnnotationKey]
	}
	if interconnectName == "" {
		interconnectName = util.GetResourceName(slice.Name, r.ClusterHash)
	}

	// Stamp interconnect-name and interconnect-zone together in one metadata patch BEFORE calling insert.
	// If we are retrying after an asynchronous insert failure (where SubsliceLastOpAnnotation was recorded
	// and the slice later transitioned ACTIVATING -> 404 -> SliceCreationFailed), increment retry-attempt
	// and clear the old operation annotation so the new insert uses a fresh requestID.
	needsAsyncRetryIncrement := reason == util.SliceCreationFailed &&
		slice.Annotations != nil &&
		slice.Annotations[util.SubsliceLastOpAnnotation] != ""
	if slice.Annotations == nil ||
		slice.Annotations[util.AIRInterconnectNameAnnotationKey] != interconnectName ||
		slice.Annotations[util.AIRInterconnectZoneAnnotationKey] != zone ||
		needsAsyncRetryIncrement {
		patchMeta := client.MergeFrom(slice.DeepCopy())
		if slice.Annotations == nil {
			slice.Annotations = make(map[string]string)
		}
		slice.Annotations[util.AIRInterconnectNameAnnotationKey] = interconnectName
		slice.Annotations[util.AIRInterconnectZoneAnnotationKey] = zone
		if needsAsyncRetryIncrement {
			util.IncrementRetryAttempt(slice)
			delete(slice.Annotations, util.SubsliceLastOpAnnotation)
		}
		if err := r.Client.Patch(ctx, slice, patchMeta); err != nil {
			log.Error(err, "Failed to patch interconnect annotations on AIR slice")
			return "", "", err
		}
	}

	if slice.Status.ObservedGeneration != slice.ObjectMeta.Generation {
		patchStatus := client.MergeFrom(slice.DeepCopy())
		slice.Status.ObservedGeneration = slice.ObjectMeta.Generation
		if err := r.Status().Patch(ctx, slice, patchStatus); err != nil {
			log.Error(err, "Failed to update ObservedGeneration before AIR slice formation")
			return "", "", err
		}
	}
	return zone, interconnectName, nil
}

// airRealTimeState maps the real-time AcceleratorInterconnect fetched right after insert to a Slice
// condition (reason, status, message). A non-nil error is returned when the interconnect is missing, owned
// by another Slice, or in a state that cannot follow a successful insert.
func (r *SliceReconciler) airRealTimeState(
	ctx context.Context,
	slice *slicev1beta1.Slice,
	zone string,
	air *previewcompute.AcceleratorInterconnect,
) (string, metav1.ConditionStatus, string, error) {
	if air == nil {
		message := r.resolveMissingAirOpErrorMessage(ctx, slice, zone)
		return util.SliceCreationFailed, metav1.ConditionFalse, message,
			fmt.Errorf("accelerator interconnect not found after insert: %s", message)
	}
	if air.Description != string(slice.UID) {
		err := fmt.Errorf("accelerator interconnect %q is owned by %q, expected %q", air.Name, air.Description, slice.UID)
		return util.SliceCreationFailed, metav1.ConditionFalse, err.Error(), err
	}
	state := string(util.AIRStateActivating)
	if air.Status != nil && air.Status.State != "" {
		state = air.Status.State
	}
	switch state {
	case string(util.AIRStateActive), string(util.AIRStateActiveDegraded):
		return state, metav1.ConditionTrue, "", nil
	case string(util.AIRStateActivating):
		return state, metav1.ConditionUnknown, util.SliceFormationInProgress, nil
	case string(util.AIRStateFailed):
		message := "AcceleratorInterconnect is in FAILED state"
		if air.Status.StateDetails != nil && air.Status.StateDetails.Error != nil {
			var msgs []string
			for _, e := range air.Status.StateDetails.Error.Errors {
				if e != nil && (e.Code != "" || e.Message != "") {
					msgs = append(msgs, strings.TrimPrefix(e.Code+": "+e.Message, ": "))
				}
			}
			if len(msgs) > 0 {
				message = strings.Join(msgs, "; ")
			}
		}
		return state, metav1.ConditionFalse, message, nil
	default:
		err := fmt.Errorf("accelerator interconnect %q is in unexpected state %q after insert", air.Name, state)
		return util.SliceCreationFailed, metav1.ConditionFalse, err.Error(), err
	}
}

func (r *SliceReconciler) labelActiveAirSliceNodes(ctx context.Context, slice *slicev1beta1.Slice) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	// Condition is ACTIVE / ACTIVE_DEGRADED: ensure relational cache is updated and apply node scheduling labels.
	partitionIDs := append([]string{}, slice.Spec.PartitionIds...)
	if err := r.RelationalCache.AddSlice(slice.Name, partitionIDs, slice.Spec.Topology); err != nil {
		log.Error(err, "Failed to update AIR slice in relational cache when active")
		return ctrl.Result{}, err
	}

	labelsToApply := util.NodeLabels{
		RegularLabels: map[string]string{
			util.TopologyLabelKey: slice.Spec.Topology,
			util.SliceLabelKey:    slice.Name,
		},
	}
	if r.EnableLinkedRunner {
		labelsToApply.LinkedRunnerLabels = map[string]string{
			fmt.Sprintf("%s-%s", util.SliceLabelKey, slice.Name): "true",
		}
	}
	labelAction := action.NewLabelNodesAction(r.KubeHelper, labelsToApply, r.EnableHighNodeLabelingConcurrency)
	if err := r.SliceEngine.Execute(ctx, r.Client, slice, labelAction); err != nil {
		log.Error(err, "Failed to label nodes for AIR slice")
		return ctrl.Result{}, err
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(slice), slice); err != nil {
		log.Error(err, "Failed to re-fetch AIR slice before updating NodeLabeled condition")
		return ctrl.Result{}, err
	}
	if _, err := util.PatchSliceCondition(ctx, r.Client, slice, util.NodeLabeled, metav1.ConditionTrue, util.NodeLabelIsAdded, util.NodeLabelingCompleted, r.MetricsExporter); err != nil {
		log.Error(err, "Failed to update NodeLabeled condition for AIR slice")
		return ctrl.Result{}, err
	}
	if provisioned := formatAirProvisionedPartitions(slice.Spec.PartitionIds); provisioned != "" &&
		(slice.Annotations == nil || slice.Annotations[util.SubsliceProvisionedPartitionAnnotation] != provisioned) {
		patch := client.MergeFrom(slice.DeepCopy())
		if slice.Annotations == nil {
			slice.Annotations = make(map[string]string)
		}
		slice.Annotations[util.SubsliceProvisionedPartitionAnnotation] = provisioned
		if err := r.Client.Patch(ctx, slice, patch); err != nil {
			log.Error(err, "Failed to stamp provisioned-partition annotation on active AIR slice")
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

// handleAirSliceUpdate handles Pattern 1 (0 -> N) and Pattern 2 (N -> 0) updates for an AIR-backed Slice.
func (r *SliceReconciler) handleAirSliceUpdate(ctx context.Context, slice *slicev1beta1.Slice, expectedGeneration int64) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	targetPartitions := slice.Spec.PartitionIds

	// Pattern 1: 0 -> N Update
	if len(targetPartitions) > 0 {
		log.Info("Detected AIR slice 0->N update", "generation", expectedGeneration, "partitions", targetPartitions)
		shouldProceed, err := r.handlePreflightChecks(ctx, slice)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !shouldProceed {
			return r.patchObservedGeneration(ctx, slice, expectedGeneration)
		}
		return r.handleAirSliceFormation(ctx, slice)
	}

	// Pattern 2: N -> 0 Update
	log.Info("Detected AIR slice N->0 update", "generation", expectedGeneration)
	return r.handleAirSliceScaleDownToZero(ctx, slice, expectedGeneration)
}

func (r *SliceReconciler) handleAirSliceScaleDownToZero(ctx context.Context, slice *slicev1beta1.Slice, expectedGeneration int64) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	// 1. Immediate Unlabeling: strip slice and topology labels across all previously provisioned partitions.
	if partitions := r.getEffectiveAirPartitions(slice); len(partitions) > 0 {
		if err := r.unlabelAirSliceNodes(ctx, slice, partitions); err != nil {
			return ctrl.Result{}, err
		}
	}

	condition, _ := util.FindSliceCondition(slice, slicev1beta1.SliceStateConditionType)
	reason := condition.Reason

	neverCreatedInGCE := (reason == "" || reason == util.SliceNotCreated || reason == util.SliceCreationFailed) &&
		!util.HasAIRInterconnectAnnotations(slice)
	if !neverCreatedInGCE {
		interconnectName, zone, err := util.GetAIRInterconnectIdentity(slice)
		if err != nil {
			log.Error(err, "Cannot tear down AIR slice during N->0 update without stamped interconnect identity")
			return ctrl.Result{}, err
		}

		// 2. Deterministic Teardown & 404 Optical Barrier:
		// Query real-time GCE state; send DELETE if not yet DEACTIVATING, and requeue every 2s until GCE returns 404.
		air, getErr := r.GCEHelper.GetAcceleratorInterconnect(ctx, r.ProjectNumber, zone, interconnectName)
		if getErr != nil {
			log.Error(getErr, "Failed to get real-time AcceleratorInterconnect state from GCE during N->0 update")
			return ctrl.Result{}, getErr
		}
		if air != nil && !airOwnedBySlice(air, slice) {
			log.Info("WARNING: AcceleratorInterconnect named by the Slice is not owned by it; not deleting it during N->0 update",
				"interconnect", interconnectName, "zone", zone, "owner", air.Description, "sliceUID", slice.UID)
			air = nil
		}
		if air != nil {
			gceState := ""
			if air.Status != nil {
				gceState = air.Status.State
			}
			if gceState != string(util.AIRStateDeactivating) {
				log.Info("Sending DELETE request for AIR slice during N->0 update", "interconnect", interconnectName, "zone", zone, "gceState", gceState)
				deformAction := action.NewDeformAirSliceAction(r.GCEHelper, r.ProjectNumber, zone, interconnectName)
				if delErr := r.SliceEngine.Execute(ctx, r.Client, slice, deformAction); delErr != nil {
					log.Error(delErr, "Failed to delete AcceleratorInterconnect during N->0 update")
					return ctrl.Result{}, delErr
				}
			}
			if reason != string(util.AIRStateDeactivating) {
				if _, patchErr := util.PatchSliceCondition(
					ctx, r.Client,
					slice, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse,
					string(util.AIRStateDeactivating), "Deactivating AcceleratorInterconnect",
					r.MetricsExporter,
				); patchErr != nil {
					log.Error(patchErr, "Failed to patch AIR slice condition to DEACTIVATING during N->0 update")
					return ctrl.Result{}, patchErr
				}
			}
			log.Info("AcceleratorInterconnect still present in GCE during N->0 update, waiting for 404 barrier",
				"interconnect", interconnectName, "zone", zone, "gceState", gceState, "requeueAfter", airDeleteInitialPollInterval)
			return ctrl.Result{RequeueAfter: airDeleteInitialPollInterval}, nil
		}
	}

	// 3. Relational Cache Eviction
	if err := r.RelationalCache.DeleteSlice(slice.Name); err != nil {
		log.Error(err, "Failed to remove AIR slice from relational cache after N->0 update")
	}

	// 4. Patch conditions to the hibernated state (SliceNotCreated / NodeLabelIsRemoved) before clearing
	// interconnect identity annotations and advancing ObservedGeneration. Ordering these three writes keeps
	// every intermediate state re-enterable on error or deletion:
	// - conditions patched, identity still set: re-entry GETs 404 and continues;
	// - identity cleared, ObservedGeneration not yet advanced: neverCreatedInGCE is true and re-entry continues.
	if err := r.patchAirHibernatedConditions(ctx, slice); err != nil {
		log.Error(err, "Failed to patch AIR slice conditions after N->0 update")
		return ctrl.Result{}, err
	}

	// 5. Clear provisioned-partition, last-operation-id and interconnect identity annotations
	if err := r.clearAirProvisionedAnnotations(ctx, slice); err != nil {
		log.Error(err, "Failed to clear provisioned annotations on AIR slice after N->0 update")
		return ctrl.Result{}, err
	}

	// 6. Advance ObservedGeneration last so any earlier failure causes the next reconcile to re-enter N->0.
	if _, err := r.patchObservedGeneration(ctx, slice, expectedGeneration); err != nil {
		log.Error(err, "Failed to patch AIR slice observedGeneration after N->0 update")
		return ctrl.Result{}, err
	}

	log.Info("AIR slice N->0 update complete.")
	return ctrl.Result{}, nil
}

func (r *SliceReconciler) patchAirHibernatedConditions(ctx context.Context, slice *slicev1beta1.Slice) error {
	baseSlice := slice.DeepCopy()
	readyChanged := meta.SetStatusCondition(&slice.Status.Conditions, metav1.Condition{
		Type:               slicev1beta1.SliceStateConditionType,
		Status:             metav1.ConditionUnknown,
		LastTransitionTime: metav1.Now(),
		Reason:             util.SliceNotCreated,
		Message:            "Slice update completed successfully",
	})
	nodeChanged := meta.SetStatusCondition(&slice.Status.Conditions, metav1.Condition{
		Type:               util.NodeLabeled,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             util.NodeLabelIsRemoved,
		Message:            util.NodeLabelingCompleted,
	})
	if !readyChanged && !nodeChanged {
		return nil
	}
	return r.Status().Patch(ctx, slice, client.MergeFrom(baseSlice))
}

func (r *SliceReconciler) persistAirFormationAnnotations(ctx context.Context, slice *slicev1beta1.Slice) error {
	opName := ""
	if slice.Annotations != nil {
		opName = slice.Annotations[util.SubsliceLastOpAnnotation]
	}
	provisioned := formatAirProvisionedPartitions(slice.Spec.PartitionIds)
	if opName == "" && provisioned == "" {
		return nil
	}

	current := &slicev1beta1.Slice{}
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(slice), current); err != nil {
		return fmt.Errorf("failed to get current slice for AIR annotation patch: %w", err)
	}

	patchBase := client.MergeFrom(current.DeepCopy())
	if current.Annotations == nil {
		current.Annotations = make(map[string]string)
	}
	changed := false
	if opName != "" && current.Annotations[util.SubsliceLastOpAnnotation] != opName {
		current.Annotations[util.SubsliceLastOpAnnotation] = opName
		changed = true
	}
	if provisioned != "" && current.Annotations[util.SubsliceProvisionedPartitionAnnotation] != provisioned {
		current.Annotations[util.SubsliceProvisionedPartitionAnnotation] = provisioned
		changed = true
	}
	if !changed {
		return nil
	}
	if err := r.Client.Patch(ctx, current, patchBase); err != nil {
		return err
	}
	slice.Annotations = current.Annotations
	slice.ResourceVersion = current.ResourceVersion
	return nil
}

// clearAirProvisionedAnnotations clears the provisioned-partition, last-operation and interconnect identity
// annotations once the AcceleratorInterconnect is gone after an N->0 update. The identity (name + zone) is
// stamped again from the new partitions before the next insert, so a reactivation (0->N) can use partitions
// in another zone.
func (r *SliceReconciler) clearAirProvisionedAnnotations(ctx context.Context, slice *slicev1beta1.Slice) error {
	if slice.Annotations == nil {
		return nil
	}
	keys := []string{
		util.SubsliceProvisionedPartitionAnnotation,
		util.SubsliceLastOpAnnotation,
		util.AIRInterconnectNameAnnotationKey,
		util.AIRInterconnectZoneAnnotationKey,
	}
	found := false
	for _, key := range keys {
		if _, ok := slice.Annotations[key]; ok {
			found = true
		}
	}
	if !found {
		return nil
	}
	patchBase := client.MergeFrom(slice.DeepCopy())
	for _, key := range keys {
		delete(slice.Annotations, key)
	}
	return r.Client.Patch(ctx, slice, patchBase)
}

// airOwnedBySlice reports whether an AcceleratorInterconnect was created for this Slice: inserts record the
// Slice UID in the interconnect description. The controller never deletes an interconnect it doesn't own.
func airOwnedBySlice(air *previewcompute.AcceleratorInterconnect, slice *slicev1beta1.Slice) bool {
	return air != nil && air.Description == string(slice.UID)
}

func (r *SliceReconciler) getEffectiveAirPartitions(slice *slicev1beta1.Slice) []string {
	if slice.Annotations != nil {
		if parts := parseAirProvisionedPartitions(slice.Annotations[util.SubsliceProvisionedPartitionAnnotation]); len(parts) > 0 {
			return parts
		}
	}
	if len(slice.Spec.PartitionIds) > 0 {
		return append([]string(nil), slice.Spec.PartitionIds...)
	}
	if r.RelationalCache != nil {
		if sliceInfo, found := r.RelationalCache.GetSliceInfo(slice.Name); found && len(sliceInfo.PartitionIDs) > 0 {
			return append([]string(nil), sliceInfo.PartitionIDs...)
		}
	}
	return nil
}

func (r *SliceReconciler) unlabelAirSliceNodes(ctx context.Context, slice *slicev1beta1.Slice, partitions []string) error {
	if len(partitions) == 0 {
		return nil
	}
	log := ctrl.LoggerFrom(ctx)
	labelsToCheck := util.NodeLabels{
		RegularLabels: map[string]string{
			util.TopologyLabelKey: slice.Spec.Topology,
			util.SliceLabelKey:    slice.Name,
		},
	}
	if r.EnableLinkedRunner {
		labelsToCheck.LinkedRunnerLabels = map[string]string{
			fmt.Sprintf("%s-%s", util.SliceLabelKey, slice.Name): "true",
		}
	}
	allUnlabeled, err := r.KubeHelper.CheckNodeLabels(ctx, partitions, labelsToCheck, false)
	if err != nil {
		log.Error(err, "Failed to check node labels for AIR slice")
		return err
	}
	if allUnlabeled {
		return nil
	}

	labelKeys := util.NodeLabelKeys{
		RegularLabels: []string{util.TopologyLabelKey, util.SliceLabelKey},
	}
	if r.EnableLinkedRunner {
		labelKeys.LinkedRunnerLabels = []string{
			fmt.Sprintf("%s-%s", util.SliceLabelKey, slice.Name),
		}
	}
	unlabelAction := action.NewUnlabelNodesWithPartitionsAction(r.KubeHelper, labelKeys, r.EnableHighNodeLabelingConcurrency, partitions)
	if err := r.SliceEngine.Execute(ctx, r.Client, slice, unlabelAction); err != nil {
		log.Error(err, "Failed to unlabel nodes for AIR slice")
		return err
	}
	if _, err := util.PatchSliceCondition(ctx, r.Client, slice, util.NodeLabeled, metav1.ConditionFalse, util.NodeLabelIsRemoved, util.NodeLabelingCompleted, r.MetricsExporter); err != nil {
		log.Error(err, "Failed to update NodeLabeled condition for AIR slice")
		return err
	}
	return nil
}

func formatAirProvisionedPartitions(partitionIDs []string) string {
	if len(partitionIDs) == 0 {
		return ""
	}
	return strings.Join(partitionIDs, ",")
}

func parseAirProvisionedPartitions(raw string) []string {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

// airDeletePollBackoff computes an exponential backoff interval in [airDeleteInitialPollInterval, airDeleteMaxPollInterval]
// for polling an AcceleratorInterconnect that is already DEACTIVATING in GCE.
// Because total elapsed time after step k of base-2 backoff starting at d0 is d0*(2^k - 1),
// setting next delay = d0 + elapsed yields base-2 exponential backoff (2s -> 4s -> 8s -> 16s -> 30s)
// without requiring extra persisted state.
func airDeletePollBackoff(condition metav1.Condition, slice *slicev1beta1.Slice) time.Duration {
	var startTime time.Time
	if condition.Reason == string(util.AIRStateDeactivating) && !condition.LastTransitionTime.IsZero() {
		startTime = condition.LastTransitionTime.Time
	} else if slice != nil && slice.DeletionTimestamp != nil && !slice.DeletionTimestamp.IsZero() {
		startTime = slice.DeletionTimestamp.Time
	}

	elapsed := airDeleteInitialPollInterval
	if !startTime.IsZero() {
		if since := time.Since(startTime); since > elapsed {
			elapsed = since
		}
	}

	delay := airDeleteInitialPollInterval + elapsed
	if delay > airDeleteMaxPollInterval {
		return airDeleteMaxPollInterval
	}
	return delay
}

// handleAirSliceDeletion handles the specific logic for deleting an AIR-backed Slice.
func (r *SliceReconciler) handleAirSliceDeletion(ctx context.Context, slice *slicev1beta1.Slice) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	log.Info("Detected AIR slice deletion request.")

	// --- STAGE 1: Unlabel Nodes ---
	if partitions := r.getEffectiveAirPartitions(slice); len(partitions) > 0 {
		if err := r.unlabelAirSliceNodes(ctx, slice, partitions); err != nil {
			return ctrl.Result{}, err
		}
	}

	condition, _ := util.FindSliceCondition(slice, slicev1beta1.SliceStateConditionType)
	reason := condition.Reason

	// Interconnect identity annotations are stamped BEFORE calling insert.
	// Only slices that never stamped annotations AND never progressed past initialization/preflight
	// are guaranteed not to have an AcceleratorInterconnect in GCE.
	neverCreatedInGCE := (reason == "" || reason == util.SliceNotCreated || reason == util.SliceCreationFailed) &&
		!util.HasAIRInterconnectAnnotations(slice)
	if neverCreatedInGCE {
		log.Info("AIR slice never created in GCE, proceeding to delete.")
		return ctrl.Result{}, nil
	}

	interconnectName, zone, err := util.GetAIRInterconnectIdentity(slice)
	if err != nil {
		log.Error(err, "Cannot delete AIR slice without stamped interconnect identity; retaining finalizer")
		return ctrl.Result{}, err
	}

	// --- STAGE 2: Query real-time GCE state to drive deletion and verify 404 barrier ---
	// - no interconnect (404 / nil) -> proceed directly to finalization;
	// - any state other than DEACTIVATING -> (re)send the idempotent DELETE;
	// - DEACTIVATING -> back off until the 404 barrier is reached.
	// Per the AIR service implementation, only a user-initiated delete transitions an interconnect
	// to DEACTIVATING, and the delete operation retries internally until it succeeds.
	air, getErr := r.GCEHelper.GetAcceleratorInterconnect(ctx, r.ProjectNumber, zone, interconnectName)
	if getErr != nil {
		log.Error(getErr, "Failed to get real-time AcceleratorInterconnect state from GCE for deletion")
		return ctrl.Result{}, getErr
	}
	if air == nil {
		log.Info("AcceleratorInterconnect not found in GCE (404), proceeding to delete.", "interconnect", interconnectName, "zone", zone)
		return ctrl.Result{}, nil
	}
	if !airOwnedBySlice(air, slice) {
		log.Info("WARNING: AcceleratorInterconnect named by the Slice is not owned by it; not deleting it, proceeding to delete the Slice",
			"interconnect", interconnectName, "zone", zone, "owner", air.Description, "sliceUID", slice.UID)
		return ctrl.Result{}, nil
	}

	gceState := ""
	if air.Status != nil {
		gceState = air.Status.State
	}
	if gceState != string(util.AIRStateDeactivating) {
		log.Info("Sending DELETE request for AIR slice", "interconnect", interconnectName, "zone", zone, "gceState", gceState)
		deformAction := action.NewDeformAirSliceAction(r.GCEHelper, r.ProjectNumber, zone, interconnectName)
		if delErr := r.SliceEngine.Execute(ctx, r.Client, slice, deformAction); delErr != nil {
			log.Error(delErr, "Failed to delete AcceleratorInterconnect")
			return ctrl.Result{}, delErr
		}
		if reason != string(util.AIRStateDeactivating) {
			if _, patchErr := util.PatchSliceCondition(
				ctx, r.Client,
				slice, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse,
				string(util.AIRStateDeactivating), "Deactivating AcceleratorInterconnect",
				r.MetricsExporter,
			); patchErr != nil {
				log.Error(patchErr, "Failed to patch AIR slice condition to DEACTIVATING")
				return ctrl.Result{}, patchErr
			}
		}
		return ctrl.Result{RequeueAfter: airDeleteInitialPollInterval}, nil
	}

	if reason != string(util.AIRStateDeactivating) {
		if _, patchErr := util.PatchSliceCondition(
			ctx, r.Client,
			slice, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse,
			string(util.AIRStateDeactivating), "Deactivating AcceleratorInterconnect",
			r.MetricsExporter,
		); patchErr != nil {
			log.Error(patchErr, "Failed to patch AIR slice condition to DEACTIVATING")
			return ctrl.Result{}, patchErr
		}
		return ctrl.Result{RequeueAfter: airDeleteInitialPollInterval}, nil
	}

	requeueAfter := airDeletePollBackoff(condition, slice)
	log.Info("AcceleratorInterconnect is still deactivating in GCE, waiting for 404 barrier.",
		"interconnect", interconnectName, "zone", zone, "gceState", gceState, "requeueAfter", requeueAfter)
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

// cacheSyncUpAir synchronizes the relational cache for an AIR-backed Slice against GCE.
func (r *SliceReconciler) cacheSyncUpAir(ctx context.Context, slice *slicev1beta1.Slice) error {
	log := ctrl.LoggerFrom(ctx)
	_, hasEntry := r.RelationalCache.GetSliceInfo(slice.Name)
	condition, _ := util.FindSliceCondition(slice, slicev1beta1.SliceStateConditionType)
	reason := condition.Reason

	if !hasEntry && reason == util.SliceCreationFailed {
		return nil
	}

	shouldVerifyDeletion := (reason == util.SliceCreationFailed || reason == util.SliceNotCreated) && hasEntry
	shouldVerifyAddition := !hasEntry && reason != util.SliceNotCreated && len(slice.Spec.PartitionIds) > 0
	if !shouldVerifyDeletion && !shouldVerifyAddition {
		return nil
	}

	interconnectName, zone, err := util.GetAIRInterconnectIdentity(slice)
	if err != nil {
		return err
	}

	air, err := r.GCEHelper.GetAcceleratorInterconnect(ctx, r.ProjectNumber, zone, interconnectName)
	if err != nil {
		return err
	}

	if air == nil {
		return r.handleMissingAirInterconnect(ctx, slice, interconnectName, zone, condition, hasEntry)
	}

	if !hasEntry {
		partIDs := append([]string{}, slice.Spec.PartitionIds...)
		if air.Params != nil && air.Params.CapacityPool != nil && len(air.Params.CapacityPool.PartitionIds) > 0 {
			partIDs = air.Params.CapacityPool.PartitionIds
		}
		topo := slice.Spec.Topology
		if air.AcceleratorTopology != "" {
			topo = air.AcceleratorTopology
		}
		if err := r.RelationalCache.AddSlice(slice.Name, partIDs, topo); err != nil {
			log.Error(err, "Failed to backfill AIR slice into relational cache", "interconnect", interconnectName)
			return err
		}
		log.Info("Backfilled AIR Slice into Relational Cache", "interconnect", interconnectName)
	}
	return nil
}

// handleMissingAirInterconnect evicts a missing AcceleratorInterconnect from RelationalCache
// and transitions ACTIVATING -> 404 (or enriches MMIGNotFound) to SliceCreationFailed with any operation error.
func (r *SliceReconciler) handleMissingAirInterconnect(
	ctx context.Context,
	slice *slicev1beta1.Slice,
	interconnectName, zone string,
	condition metav1.Condition,
	hasEntry bool,
) error {
	log := ctrl.LoggerFrom(ctx)
	if hasEntry {
		log.Info("AcceleratorInterconnect not found in GCE, removing from relational cache", "interconnect", interconnectName)
		if err := r.RelationalCache.DeleteSlice(slice.Name); err != nil {
			return err
		}
	}

	reason := condition.Reason
	isActivating := reason == string(util.AIRStateActivating) || reason == util.DynamicSliceActivating
	isNotFoundFailure := reason == util.SliceCreationFailed && condition.Message == util.MMIGNotFound
	if r.isSliceDeleting(slice) || (!isActivating && !isNotFoundFailure) {
		return nil
	}

	// Per the GCE AIR service implementation, a failed insert is rolled back and its
	// AcceleratorInterconnect record is deleted, so ACTIVATING -> 404 indicates a failed insert.
	errMsg := r.resolveMissingAirOpErrorMessage(ctx, slice, zone)
	if isActivating || errMsg != condition.Message {
		log.Info("Marking AIR slice as SliceCreationFailed because AcceleratorInterconnect is absent in GCE",
			"slice", slice.Name, "interconnect", interconnectName, "message", errMsg)
		if _, patchErr := util.PatchSliceCondition(
			ctx, r.Client,
			slice, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse,
			util.SliceCreationFailed, errMsg,
			r.MetricsExporter,
		); patchErr != nil {
			return patchErr
		}
	}
	return nil
}

func (r *SliceReconciler) resolveMissingAirOpErrorMessage(ctx context.Context, slice *slicev1beta1.Slice, zone string) string {
	if slice.Annotations == nil {
		return util.MMIGNotFound
	}
	opName := slice.Annotations[util.SubsliceLastOpAnnotation]
	if opName == "" {
		return util.MMIGNotFound
	}
	op, opErr := r.GCEHelper.GetZonalOperation(ctx, r.ProjectNumber, zone, opName)
	if opErr != nil {
		ctrl.LoggerFrom(ctx).Error(opErr, "Failed to get zonal operation for missing AcceleratorInterconnect",
			"slice", slice.Name, "zone", zone, "operation", opName)
		return util.MMIGNotFound
	}
	if formatted := util.FormatZonalOperationError(op, opName); formatted != "" {
		return formatted
	}
	return util.MMIGNotFound
}
