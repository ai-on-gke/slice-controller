// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gcehelper

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"sync"

	betacompute "google.golang.org/api/compute/v0.beta"
	previewcompute "google.golang.org/api/compute/v1.preview"
	"google.golang.org/api/googleapi"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	slicev1beta1 "slice-controller/api/v1beta1"
	"slice-controller/internal/cache"
	"slice-controller/internal/metrics"
	"slice-controller/internal/util"
	"slice-controller/services"
)

const (
	// Op timeout
	opTimeoutPeriod = 60 * time.Second
	// Op poll interval
	opPollInterval = 2 * time.Second

	// Workload policy type
	highThroughput = "HIGH_THROUGHPUT"
)

var (
	// airInsertOpTimeout and airInsertPollInterval control how long CreateAcceleratorInterconnect waits on
	// the insert operation (same defaults as other operations); variables so tests can shorten them.
	airInsertOpTimeout    = opTimeoutPeriod
	airInsertPollInterval = opPollInterval
)

// MigAction represents the action performed on a MIG (e.g., attach, detach).
type MigAction string

const (
	// MigActionAttach represents an attach action.
	MigActionAttach MigAction = "attach"
	// MigActionDetach represents a detach action.
	MigActionDetach MigAction = "detach"
)

// Client is an interface for a GCE client.
type GCEClient interface {
	CreateWorkloadPolicy(ctx context.Context, projectID string, region string, slice *slicev1beta1.Slice, clusterHash string) error
	DeleteWorkloadPolicy(ctx context.Context, projectID string, region string, sliceName string, clusterHash string) error
	CreateMMIG(ctx context.Context, projectID string, region string, slice *slicev1beta1.Slice, clusterHash string) error
	DeleteMMIG(ctx context.Context, projectID string, region string, sliceName string, clusterHash string) error
	AttachMIGsToMMIG(ctx context.Context, projectID string, region string, sliceName string, cubes []util.CubeInfo, clusterHash string, uid types.UID, generation int64, retryAttempt int64) error
	DetachMIGsFromMMIG(ctx context.Context, projectID string, region string, sliceName string, cubes []util.CubeInfo, clusterHash string, uid types.UID, generation int64) error
	DetachPivotMIGFromMMIG(ctx context.Context, projectID, region string, pivotCube util.CubeInfo, uid types.UID, generation int64) (string, error)
	GetAvailableAcceleratorTopologies(ctx context.Context, projectID, zone, igmName string) (cache.AcceleratorTopologies, error)
	GetZonalOperation(ctx context.Context, project, zone, operationName string) (*betacompute.Operation, error)
	GetMMIGHealthStatus(ctx context.Context, projectID string, region string, sliceName string) (cache.SuperSliceHealthStatus, error)
	ListMultiMigMembers(ctx context.Context, projectID, region, mmigName string) ([]*betacompute.MultiMigMember, error)
	ConfigureAcceleratorTopology(ctx context.Context, projectID, zone, igmName string, req *betacompute.InstanceGroupManagersConfigureAcceleratorTopologiesRequest, requestId string) (*betacompute.Operation, error)
	CreateAcceleratorInterconnect(ctx context.Context, projectID, zone string, slice *slicev1beta1.Slice, clusterHash string) error
	DeleteAcceleratorInterconnect(ctx context.Context, projectID, zone, interconnectName string, uid types.UID, generation int64, retryAttempt int) error
	GetAcceleratorInterconnect(ctx context.Context, projectID, zone, interconnectName string) (*previewcompute.AcceleratorInterconnect, error)
	QueryFormability(ctx context.Context, projectID, zone, igmName string, subblocks []string, allowedPartitions map[string]struct{}) (cache.AcceleratorTopologies, error)
}

type getOperationFunc func(ctx context.Context, project, location, operationName string) (*betacompute.Operation, error)

type gceClientImpl struct {
	enableHighGCEConcurrency bool
	enableSubSlicing         bool
	computeService           services.ComputeServiceInterface
	// airReactivationMode is the ReactivationMode set on new AcceleratorInterconnects.
	airReactivationMode string
}

// ClientOption customizes the GCE client.
type ClientOption func(*gceClientImpl)

// WithAIRReactivationMode sets the ReactivationMode used when inserting AcceleratorInterconnects.
// An empty mode keeps the default (MANUAL).
func WithAIRReactivationMode(mode string) ClientOption {
	return func(c *gceClientImpl) {
		if mode != "" {
			c.airReactivationMode = mode
		}
	}
}

// NewClient creates a new GCE client.
func NewClient(computeService services.ComputeServiceInterface, enableHighGCEConcurrency bool, enableSubSlicing bool, opts ...ClientOption) GCEClient {
	c := &gceClientImpl{
		computeService:           computeService,
		enableHighGCEConcurrency: enableHighGCEConcurrency,
		enableSubSlicing:         enableSubSlicing,
		airReactivationMode:      services.AIRReactivationModeManual,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *gceClientImpl) CreateWorkloadPolicy(ctx context.Context, projectID string, region string, slice *slicev1beta1.Slice, clusterHash string) error {
	policy := &betacompute.ResourcePolicy{
		Name: util.GetResourceName(slice.Name, clusterHash),
		WorkloadPolicy: &betacompute.ResourcePolicyWorkloadPolicy{
			Type:                highThroughput,
			AcceleratorTopology: slice.Spec.Topology,
		},
	}
	apiCall := func() (*betacompute.Operation, error) {
		return c.computeService.CreateResourcePolicy(projectID, region, policy)
	}
	op, err := util.RetryGCECall(ctx, apiCall, util.ResourceAlreadyExists)
	if err != nil {
		return &util.APICallError{Err: fmt.Errorf("failed API call: %w", err)}
	}
	if op == nil {
		return nil
	}
	if err := c.waitForOperation(ctx, projectID, region, op.Name, c.GetRegionalOperation); err != nil {
		return &util.OperationError{Err: fmt.Errorf("failed waiting for operation: %w", err)}
	}
	return nil
}

func (c *gceClientImpl) DeleteWorkloadPolicy(ctx context.Context, projectID string, region string, sliceName string, clusterHash string) error {
	apiCall := func() (*betacompute.Operation, error) {
		return c.computeService.DeleteResourcePolicy(projectID, region, util.GetResourceName(sliceName, clusterHash))
	}
	op, err := util.RetryGCECall(ctx, apiCall, util.ResourceNotFound)
	if err != nil {
		return &util.APICallError{Err: fmt.Errorf("failed API call: %w", err)}
	}
	if op == nil {
		return nil
	}
	if err := c.waitForOperation(ctx, projectID, region, op.Name, c.GetRegionalOperation); err != nil {
		return &util.OperationError{Err: fmt.Errorf("failed waiting for operation: %w", err)}
	}
	return nil
}

func (c *gceClientImpl) CreateMMIG(ctx context.Context, projectID string, region string, slice *slicev1beta1.Slice, clusterHash string) error {
	policyName := util.GetResourceName(slice.Name, clusterHash)
	policyURL := fmt.Sprintf("projects/%s/regions/%s/resourcePolicies/%s", projectID, region, policyName)
	mmig := &betacompute.MultiMig{
		Name: policyName,
		ResourcePolicies: &betacompute.MultiMigResourcePolicies{
			WorkloadPolicy: policyURL,
		},
	}
	apiCall := func() (*betacompute.Operation, error) {
		return c.computeService.CreateMMIG(projectID, region, mmig)
	}
	op, err := util.RetryGCECall(ctx, apiCall, util.ResourceAlreadyExists)
	if err != nil {
		return &util.APICallError{Err: fmt.Errorf("failed API call: %w", err)}
	}
	if op == nil {
		return nil
	}
	if err := c.waitForOperation(ctx, projectID, region, op.Name, c.GetRegionalOperation); err != nil {
		return &util.OperationError{Err: fmt.Errorf("failed waiting for operation: %w", err)}
	}
	return nil
}

func (c *gceClientImpl) DeleteMMIG(ctx context.Context, projectID string, region string, sliceName string, clusterHash string) error {
	apiCall := func() (*betacompute.Operation, error) {
		return c.computeService.DeleteMMIG(projectID, region, util.GetResourceName(sliceName, clusterHash))
	}
	op, err := util.RetryGCECall(ctx, apiCall, util.ResourceNotFound)
	if err != nil {
		return &util.APICallError{Err: fmt.Errorf("failed API call: %w", err)}
	}
	if op == nil {
		return nil
	}
	if err := c.waitForOperation(ctx, projectID, region, op.Name, c.GetRegionalOperation); err != nil {
		return &util.OperationError{Err: fmt.Errorf("failed waiting for operation: %w", err)}
	}
	return nil
}

type cubeError struct {
	cube util.CubeInfo
	err  error
}

// handleCubeErrors processes errors received from cube operations and returns a consolidated error if any occurred.
func handleCubeErrors(action MigAction, errCh <-chan cubeError) error {
	count := len(errCh)
	if count == 0 {
		return nil
	}

	failedPartitions := make([]string, 0, count)
	errStrs := make([]string, 0, count)
	errs := make([]error, 0, count) // Slice to hold the actual error objects

	for ce := range errCh {
		errStrs = append(errStrs, ce.err.Error())
		failedPartitions = append(failedPartitions, ce.cube.PartitionId)
		errs = append(errs, ce.err) // Preserve the original typed error
	}

	if len(errs) > 0 {
		klog.Errorf("handleCubeErrors: failed to %s %s: [%s]", action, strings.Join(failedPartitions, ", "), strings.Join(errStrs, "; "))

		// Combine all typed errors into a single error tree
		joinedErr := errors.Join(errs...)

		// Wrap the joined error using %w so the reconciler can unwrap and inspect it
		return fmt.Errorf("failed to %s %s: %w", action, strings.Join(failedPartitions, ", "), joinedErr)
	}

	return nil
}

func (c *gceClientImpl) AttachMIGsToMMIG(ctx context.Context, projectID string, region string, sliceName string, cubes []util.CubeInfo, clusterHash string, uid types.UID, generation int64, retryAttempt int64) error {
	mmigName := fmt.Sprintf("projects/%s/regions/%s/multiMigs/%s", projectID, region, util.GetResourceName(sliceName, clusterHash))
	jobs := make(chan util.CubeInfo, len(cubes))
	errCh := make(chan cubeError, len(cubes))
	numWorkers := 10
	if c.enableHighGCEConcurrency {
		numWorkers = len(cubes)
	}
	var wg sync.WaitGroup

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for cube := range jobs {
				startTime := time.Now() // Start time for this specific MIG operation
				igm := &betacompute.InstanceGroupManager{
					MultiMig: mmigName,
				}
				// Generate a unique request ID for this operation to ensure idempotency and easier debugging in GCE logs.
				// The ID is based on the Slice UID, generation, operation type, a hash of the MIG name, and the retry attempt count.
				// Including the retry attempt ensures that retried operations get a new request ID and are not incorrectly deduplicated by GCE.
				reqID := util.GenerateRequestID(uid, generation, cube.MigName, util.AttachOperation, (int)(retryAttempt))
				klog.FromContext(ctx).Info("Generated request ID for attaching MIG to MMIG", "requestId", reqID, "migName", cube.MigName)
				apiCall := func() (*betacompute.Operation, error) {
					return c.computeService.PatchInstanceGroupManager(ctx, projectID, cube.Zone, cube.MigName, igm, reqID)
				}
				klog.FromContext(ctx).Info("Attaching MIG to MMIG", "mig", cube.MigName, "zone", cube.Zone, "mmig", mmigName)
				op, err := util.RetryGCECall(ctx, apiCall)
				if err != nil {
					// Wrap as APICallError and use %w to preserve the trace
					wrappedErr := &util.APICallError{Err: fmt.Errorf("partition %q (patch): %w", cube.PartitionId, err)}
					errCh <- cubeError{cube: cube, err: wrappedErr}
					metrics.RecordGceApiCall("mig_attach", startTime, err)
					continue
				}

				if err := c.waitForOperation(ctx, projectID, cube.Zone, op.Name, c.GetZonalOperation); err != nil {
					// Wrap as OperationError and use %w
					wrappedErr := &util.OperationError{Err: fmt.Errorf("partition %q (wait): %w", cube.PartitionId, err)}
					errCh <- cubeError{cube: cube, err: wrappedErr}
				}

				metrics.RecordGceApiCall("mig_attach", startTime, err)
			}
		}()
	}

	for _, cube := range cubes {
		jobs <- cube
	}
	close(jobs)

	wg.Wait()
	close(errCh)

	return handleCubeErrors(MigActionAttach, errCh)
}

func (c *gceClientImpl) DetachMIGsFromMMIG(ctx context.Context, projectID string, region string, sliceName string, cubes []util.CubeInfo, clusterHash string, uid types.UID, generation int64) error {
	jobs := make(chan util.CubeInfo, len(cubes))
	errCh := make(chan cubeError, len(cubes))
	numWorkers := 10
	if c.enableHighGCEConcurrency {
		numWorkers = len(cubes)
	}
	var wg sync.WaitGroup

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for cube := range jobs {
				startTime := time.Now() // Start time for this specific MIG operation
				igm := &betacompute.InstanceGroupManager{
					// Explicitly set this field to null in the JSON request.
					NullFields: []string{"MultiMig"},
				}
				// Generate a unique request ID for this operation to ensure idempotency and easier debugging in GCE logs.
				// The ID is based on the Slice UID, generation, operation type, and a hash of the MIG name.
				// For detaching operations in superslicing, retry count is not an important factor for request ID as detach operation validation happens without creating the operations in GCE.
				reqID := util.GenerateRequestID(uid, generation, cube.MigName, util.DetachOperation, 0)
				klog.FromContext(ctx).Info("Generated request ID for detaching MIG from MMIG", "requestId", reqID, "migName", cube.MigName)
				apiCall := func() (*betacompute.Operation, error) {
					return c.computeService.PatchInstanceGroupManager(ctx, projectID, cube.Zone, cube.MigName, igm, reqID)
				}
				klog.FromContext(ctx).Info("Detaching MIG from MMIG", "mig", cube.MigName, "zone", cube.Zone)
				op, err := util.RetryGCECall(ctx, apiCall)
				if err != nil {
					wrappedErr := &util.APICallError{Err: fmt.Errorf("Partition %q in zone %q (detach patch): %w", cube.PartitionId, cube.Zone, err)}
					errCh <- cubeError{cube: cube, err: wrappedErr}
					metrics.RecordGceApiCall("mig_detach", startTime, err)
					continue
				}
				if err := c.waitForOperation(ctx, projectID, cube.Zone, op.Name, c.GetZonalOperation); err != nil {
					wrappedErr := &util.OperationError{Err: fmt.Errorf("Partition %q in zone %q (detach wait): %w", cube.PartitionId, cube.Zone, err)}
					errCh <- cubeError{cube: cube, err: wrappedErr}
				}
				metrics.RecordGceApiCall("mig_detach", startTime, err)
			}
		}()
	}

	for _, cube := range cubes {
		jobs <- cube
	}
	close(jobs)

	wg.Wait()
	close(errCh)

	return handleCubeErrors(MigActionDetach, errCh)
}

func (c *gceClientImpl) DetachPivotMIGFromMMIG(ctx context.Context, projectID, region string, pivotCube util.CubeInfo, uid types.UID, generation int64) (string, error) {
	startTime := time.Now() // Start time for this specific MIG operation
	var opErr error
	defer func() {
		metrics.RecordGceApiCall("mig_detach_pivot", startTime, opErr)
	}()
	klog.FromContext(ctx).Info("Attempting to detach pivot MIG %q in zone %q from MMIG", pivotCube.MigName, pivotCube.Zone)

	igm := &betacompute.InstanceGroupManager{
		// Explicitly set this field to null in the JSON request.
		NullFields: []string{"MultiMig"},
	}
	// Generate a unique request ID for this operation to ensure idempotency and easier debugging in GCE logs.
	// The ID is based on the Slice UID, generation, operation type, and a hash of the MIG name.
	// For detaching operations in superslicing, retry count is not an important factor for request ID as detach operation validation happens without creating the operations in GCE.
	reqID := util.GenerateRequestID(uid, generation, pivotCube.MigName, util.DetachOperation, 0)
	klog.FromContext(ctx).Info("Generated request ID for detaching pivot MIG from MMIG", "requestId", reqID, "migName", pivotCube.MigName)
	apiCall := func() (*betacompute.Operation, error) {
		return c.computeService.PatchInstanceGroupManager(ctx, projectID, pivotCube.Zone, pivotCube.MigName, igm, reqID)
	}
	op, err := util.RetryGCECall(ctx, apiCall)
	if err != nil {
		opErr = &util.APICallError{Err: err}
		return "", opErr
	}
	return op.Name, nil
}

func (c *gceClientImpl) waitForOperation(ctx context.Context, project, location, operationName string, getFunc getOperationFunc) error {
	return c.waitForOperationWithTimeout(ctx, project, location, operationName, getFunc, opTimeoutPeriod, opPollInterval)
}

func (c *gceClientImpl) waitForOperationWithTimeout(ctx context.Context, project, location, operationName string, getFunc getOperationFunc, timeout, pollInterval time.Duration) error {
	opCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-opCtx.Done():
			return &util.TimeoutError{
				Message: fmt.Sprintf("parent context cancelled or timed out waiting for operation %s", operationName),
			}
		case <-ticker.C:
			apiCall := func() (*betacompute.Operation, error) {
				return getFunc(opCtx, project, location, operationName)
			}
			op, err := util.RetryGCECall(opCtx, apiCall)
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					return &util.TimeoutError{
						Message: fmt.Sprintf("parent context cancelled or timed out waiting for operation %s", operationName),
					}
				}
				return &util.APICallError{Err: fmt.Errorf("failed to get operation status: %w", err)}
			}

			if op.Status == util.OperationDone {
				if op.Error != nil {
					var details []util.GCEErrorDetail
					for _, e := range op.Error.Errors {
						details = append(details, util.GCEErrorDetail{
							Code:    e.Code,
							Message: e.Message,
						})
					}
					return &util.GCEOperationFailureError{
						OperationName: operationName,
						Details:       details,
					}
				}
				return nil
			}
		}
	}
}

func (c *gceClientImpl) GetRegionalOperation(ctx context.Context, project, region, operationName string) (*betacompute.Operation, error) {
	return c.computeService.GetRegionalOperation(ctx, project, region, operationName)
}

func (c *gceClientImpl) GetZonalOperation(ctx context.Context, project, zone, operationName string) (*betacompute.Operation, error) {
	return c.computeService.GetZonalOperation(ctx, project, zone, operationName)
}

func (c *gceClientImpl) GetAvailableAcceleratorTopologies(ctx context.Context, projectID, zone, igmName string) (cache.AcceleratorTopologies, error) {
	apiCall := func() (*betacompute.InstanceGroupManagersGetAvailableAcceleratorTopologiesResponse, error) {
		return c.computeService.GetAvailableAcceleratorTopologies(projectID, zone, igmName)
	}

	resp, err := util.RetryGCECall(ctx, apiCall)
	if err != nil {
		return cache.AcceleratorTopologies{}, err
	}

	topologiesInfo := make(map[string]cache.AcceleratorTopologyInfo)

	for topoID, apiTopoDetails := range resp.AcceleratorTopologiesInfo {
		if c.enableSubSlicing {
			// Sub-slicing logic: Combine topology health and instance health, and include detailed state.
			healthStatus := cache.MIGHealthStatus(apiTopoDetails.AcceleratorTopologyHealth)
			if apiTopoDetails.InstancesHealth == string(cache.MIGInstancesHealthUnhealthyOrMissing) {
				healthStatus = cache.MIGHealthStatusUnhealthy
			}

			var currentState string
			var sliceID string
			var errors []cache.AcceleratorTopologyError
			if apiTopoDetails.AcceleratorTopologyState != nil {
				currentState = apiTopoDetails.AcceleratorTopologyState.CurrentState
				sliceID = apiTopoDetails.AcceleratorTopologyState.ExternalId
				if apiTopoDetails.AcceleratorTopologyState.Error != nil {
					for _, e := range apiTopoDetails.AcceleratorTopologyState.Error.Errors {
						errors = append(errors, cache.AcceleratorTopologyError{
							Code:    e.Code,
							Message: e.Message,
						})
					}
				}
			}

			topologiesInfo[topoID] = cache.AcceleratorTopologyInfo{
				AcceleratorTopology:             apiTopoDetails.AcceleratorTopology,
				AcceleratorTopologyHealthStatus: healthStatus,
				AcceleratorTopologyState:        cache.MIGPartitionState(currentState),
				SliceID:                         sliceID,
				InstancesHealth:                 apiTopoDetails.InstancesHealth,
				Errors:                          errors,
			}
		} else {
			// Super-slicing logic: Focus on topology health as reported by the API.
			topologiesInfo[topoID] = cache.AcceleratorTopologyInfo{
				AcceleratorTopology:             apiTopoDetails.AcceleratorTopology,
				AcceleratorTopologyHealthStatus: cache.MIGHealthStatus(apiTopoDetails.AcceleratorTopologyHealth),
			}
		}
	}

	return cache.AcceleratorTopologies{
		MigName:        igmName,
		TopologiesInfo: topologiesInfo,
	}, nil
}

// GetMMIGHealthStatus retrieves the health status of a specific MMIG and its associated topologies.
func (c *gceClientImpl) GetMMIGHealthStatus(ctx context.Context, projectID string, region string, mmigName string) (cache.SuperSliceHealthStatus, error) {
	// A zero-value struct to return in case of errors.
	var zeroStatus cache.SuperSliceHealthStatus

	apiCall := func() (*betacompute.MultiMig, error) {
		return c.computeService.GetMMIG(projectID, region, mmigName)
	}

	mmig, err := util.RetryGCECall(ctx, apiCall)
	if err != nil {
		return zeroStatus, err
	}

	if mmig == nil || mmig.Status == nil || len(mmig.Status.AppliedAcceleratorTopologies) == 0 {
		return zeroStatus, fmt.Errorf("MMIG '%s' status or applied topologies are missing from the API response", mmigName)
	}

	superSliceStatus := cache.SuperSliceHealthStatus{
		MMIGName:        mmig.Name,
		TopologyHealths: []*cache.SuperSliceTopologyHealth{},
	}

	for _, topo := range mmig.Status.AppliedAcceleratorTopologies {
		if topo == nil {
			continue
		}

		topologyInfo := &cache.SuperSliceTopologyHealth{
			AcceleratorTopology: topo.AcceleratorTopology,
			HealthStatus:        cache.MMIGHealthStatus(topo.AcceleratorTopologyState),
		}

		if topo.AcceleratorTopologyStateLastCheck != nil {
			topologyInfo.LastCheckTime = topo.AcceleratorTopologyStateLastCheck.Timestamp
			if topo.AcceleratorTopologyStateLastCheck.Error != nil && len(topo.AcceleratorTopologyStateLastCheck.Error.Errors) > 0 {
				var errorMessages []string
				for _, e := range topo.AcceleratorTopologyStateLastCheck.Error.Errors {
					errorMessages = append(errorMessages, e.Message)
				}
				topologyInfo.LastCheckErrorMessages = errorMessages
			}
		}
		superSliceStatus.TopologyHealths = append(superSliceStatus.TopologyHealths, topologyInfo)
	}

	return superSliceStatus, nil
}

// ListMultiMigMembers lists all the members of a given MMIG, handling API pagination automatically.
func (c *gceClientImpl) ListMultiMigMembers(ctx context.Context, projectID, region, mmigName string) ([]*betacompute.MultiMigMember, error) {
	var allMembers []*betacompute.MultiMigMember
	pageToken := ""

	for {
		// Capture the current pageToken in the closure.
		// If RetryGCECall triggers a retry, it correctly re-uses the token for the failed page.
		currentToken := pageToken
		apiCall := func() (*betacompute.MultiMigMemberList, error) {
			return c.computeService.ListMultiMigMembers(ctx, projectID, region, mmigName, currentToken)
		}

		resp, err := util.RetryGCECall(ctx, apiCall, util.ResourceNotFound)
		if err != nil {
			return nil, fmt.Errorf("failed to list members for MMIG %q in region %q: %w", mmigName, region, err)
		}

		// Guard against nil responses
		if resp == nil {
			break
		}

		if len(resp.Items) > 0 {
			allMembers = append(allMembers, resp.Items...)
		}

		// The GCP API returns an empty NextPageToken when there are no more pages
		if resp.NextPageToken == "" {
			break
		}

		// Advance the token for the next iteration
		pageToken = resp.NextPageToken
	}

	return allMembers, nil
}
func (c *gceClientImpl) ConfigureAcceleratorTopology(ctx context.Context, projectID, zone, igmName string, req *betacompute.InstanceGroupManagersConfigureAcceleratorTopologiesRequest, requestId string) (*betacompute.Operation, error) {
	op, err := c.computeService.ConfigureAcceleratorTopology(ctx, projectID, zone, igmName, req, requestId)
	if err != nil {
		return nil, &util.APICallError{Err: fmt.Errorf("failed to configure topology: %w", err)}
	}
	if op == nil {
		return nil, nil
	}
	if err := c.waitForOperation(ctx, projectID, zone, op.Name, c.GetZonalOperation); err != nil {
		return op, &util.OperationError{Err: fmt.Errorf("failed waiting for configure topology operation: %w", err)}
	}
	return op, nil
}

// airReactivationModeOrDefault returns the configured AIR ReactivationMode, defaulting to MANUAL
// (e.g. for clients constructed without NewClient in tests).
func (c *gceClientImpl) airReactivationModeOrDefault() string {
	if c.airReactivationMode == "" {
		return services.AIRReactivationModeManual
	}
	return c.airReactivationMode
}

func (c *gceClientImpl) CreateAcceleratorInterconnect(ctx context.Context, projectID, zone string, slice *slicev1beta1.Slice, clusterHash string) error {
	interconnectName := ""
	if slice.Annotations != nil {
		interconnectName = slice.Annotations[util.AIRInterconnectNameAnnotationKey]
	}
	if interconnectName == "" {
		interconnectName = util.GetResourceName(slice.Name, clusterHash)
	}
	requestID := util.GenerateRequestID(
		slice.UID,
		slice.Status.ObservedGeneration,
		util.AirInsertResourceName(slice.Spec.Topology, slice.Spec.PartitionIds),
		util.InsertOperation,
		util.GetRetryAttempt(slice),
	)
	req := &previewcompute.AcceleratorInterconnectsInsertRequest{
		Resource: &previewcompute.AcceleratorInterconnect{
			Name:                interconnectName,
			Description:         string(slice.UID),
			AcceleratorTopology: slice.Spec.Topology,
			ReactivationMode:    c.airReactivationModeOrDefault(),
			Params: &previewcompute.AcceleratorInterconnectParams{
				CapacityPool: &previewcompute.CapacityPool{
					PartitionIds: slice.Spec.PartitionIds,
				},
			},
		},
	}
	alreadyExists := false
	apiCall := func() (*previewcompute.Operation, error) {
		alreadyExists = false
		op, err := c.computeService.InsertAcceleratorInterconnect(ctx, projectID, zone, req, requestID)
		if err != nil {
			var gerr *googleapi.Error
			if errors.As(err, &gerr) && gerr.Code == util.ResourceAlreadyExists {
				alreadyExists = true
			}
		}
		return op, err
	}
	op, err := util.RetryGCECall(ctx, apiCall, util.ResourceAlreadyExists)
	if err != nil {
		return &util.APICallError{Err: fmt.Errorf("failed to insert accelerator interconnect %q: %w", interconnectName, err)}
	}
	if alreadyExists {
		return c.verifyExistingAcceleratorInterconnect(ctx, projectID, zone, interconnectName, slice)
	}
	// As with sub-slice ConfigureAcceleratorTopology, wait for the insert operation so that GCE rejections
	// (e.g. instances still attached to a DEACTIVATING interconnect) surface synchronously as an
	// OperationError and go through the standard retry-attempt/backoff path. The insert operation stays
	// RUNNING while hardware slice formation is in progress, so a TimeoutError means formation is still
	// ongoing; the reconciler then re-fetches the AcceleratorInterconnect to decide the real-time state.
	if op != nil && op.Error != nil && len(op.Error.Errors) > 0 {
		var details []util.GCEErrorDetail
		for _, e := range op.Error.Errors {
			if e != nil {
				details = append(details, util.GCEErrorDetail{
					Code:    e.Code,
					Message: e.Message,
				})
			}
		}
		return &util.OperationError{
			Err: &util.GCEOperationFailureError{
				OperationName: op.Name,
				Details:       details,
			},
		}
	}
	if op != nil && op.Name != "" {
		if slice.Annotations == nil {
			slice.Annotations = make(map[string]string)
		}
		slice.Annotations[util.SubsliceLastOpAnnotation] = op.Name
		if op.Status != util.OperationDone {
			if err := c.waitForOperationWithTimeout(ctx, projectID, zone, op.Name, c.GetZonalOperation, airInsertOpTimeout, airInsertPollInterval); err != nil {
				// Only a finished operation with errors proves that GCE rejected the insert. Any other wait
				// error (timeout, or failing to poll the operation status — e.g. 401/403/quota exceeded, 5xx,
				// 429, or network errors) leaves the outcome unknown while GCE may still be forming the
				// interconnect: keep the operation annotation and report it as a timeout so the reconciler
				// decides from the real-time AcceleratorInterconnect.
				var opFailure *util.GCEOperationFailureError
				if errors.As(err, &opFailure) {
					delete(slice.Annotations, util.SubsliceLastOpAnnotation)
					return &util.OperationError{Err: fmt.Errorf("failed waiting for accelerator interconnect insert operation %q: %w", op.Name, err)}
				}
				var timeoutErr *util.TimeoutError
				if !errors.As(err, &timeoutErr) {
					err = &util.TimeoutError{Message: fmt.Sprintf("could not confirm accelerator interconnect insert operation %q: %v", op.Name, err)}
				}
				return &util.OperationError{Err: fmt.Errorf("failed waiting for accelerator interconnect insert operation %q: %w", op.Name, err)}
			}
		}
	}
	return nil
}

func (c *gceClientImpl) verifyExistingAcceleratorInterconnect(
	ctx context.Context,
	projectID, zone, interconnectName string,
	slice *slicev1beta1.Slice,
) error {
	existing, err := c.GetAcceleratorInterconnect(ctx, projectID, zone, interconnectName)
	if err != nil {
		return &util.APICallError{
			Err: fmt.Errorf("accelerator interconnect %q already exists, but failed to fetch it for verification: %w", interconnectName, err),
		}
	}
	if existing == nil {
		return &util.APICallError{
			Err: fmt.Errorf("accelerator interconnect %q returned 409 on insert, but was not found on subsequent GET (likely finished deleting)", interconnectName),
		}
	}
	expectedOwner := string(slice.UID)
	if expectedOwner == "" || existing.Description != expectedOwner {
		return &util.APICallError{
			Err: fmt.Errorf("accelerator interconnect %q already exists with owner UID %q, expected %q", interconnectName, existing.Description, expectedOwner),
		}
	}
	if existing.AcceleratorTopology != slice.Spec.Topology {
		return &util.APICallError{
			Err: fmt.Errorf("accelerator interconnect %q already exists with topology %q, expected %q", interconnectName, existing.AcceleratorTopology, slice.Spec.Topology),
		}
	}
	if existing.Params != nil && existing.Params.CapacityPool != nil && len(existing.Params.CapacityPool.PartitionIds) > 0 {
		gotPartitions := slices.Clone(existing.Params.CapacityPool.PartitionIds)
		wantPartitions := slices.Clone(slice.Spec.PartitionIds)
		slices.Sort(gotPartitions)
		slices.Sort(wantPartitions)
		if !slices.Equal(gotPartitions, wantPartitions) {
			return &util.APICallError{
				Err: fmt.Errorf("accelerator interconnect %q already exists with partitions %v, expected %v", interconnectName, existing.Params.CapacityPool.PartitionIds, slice.Spec.PartitionIds),
			}
		}
	}
	if existing.Status != nil && existing.Status.State == string(util.MMIGHealthStatusDeactivating) {
		return &util.APICallError{
			Err: fmt.Errorf("accelerator interconnect %q already exists and is currently %s", interconnectName, existing.Status.State),
		}
	}
	return nil
}

func (c *gceClientImpl) DeleteAcceleratorInterconnect(ctx context.Context, projectID, zone, interconnectName string, uid types.UID, generation int64, retryAttempt int) error {
	requestID := util.GenerateRequestID(uid, generation, "", util.DeleteOperation, retryAttempt)
	apiCall := func() (*previewcompute.Operation, error) {
		return c.computeService.DeleteAcceleratorInterconnect(ctx, projectID, zone, interconnectName, requestID)
	}
	_, err := util.RetryGCECall(ctx, apiCall, util.ResourceNotFound)
	if err != nil {
		return &util.APICallError{Err: fmt.Errorf("failed to delete accelerator interconnect %q: %w", interconnectName, err)}
	}
	return nil
}

func (c *gceClientImpl) GetAcceleratorInterconnect(ctx context.Context, projectID, zone, interconnectName string) (*previewcompute.AcceleratorInterconnect, error) {
	apiCall := func() (*previewcompute.AcceleratorInterconnect, error) {
		return c.computeService.GetAcceleratorInterconnect(ctx, projectID, zone, interconnectName)
	}
	air, err := util.RetryGCECall(ctx, apiCall, util.ResourceNotFound)
	if err != nil {
		return nil, &util.APICallError{Err: fmt.Errorf("failed to get accelerator interconnect %q: %w", interconnectName, err)}
	}
	return air, nil
}

func (c *gceClientImpl) QueryFormability(
	ctx context.Context,
	projectID, zone, igmName string,
	subblocks []string,
	allowedPartitions map[string]struct{},
) (cache.AcceleratorTopologies, error) {
	var zeroTopologies cache.AcceleratorTopologies
	req := &previewcompute.QueryFormabilityRequest{
		Subblocks: subblocks,
	}
	var allItems []*previewcompute.PartitionFormability
	pageToken := ""

	for {
		currentToken := pageToken
		apiCall := func() (*previewcompute.QueryFormabilityResponse, error) {
			return c.computeService.QueryFormability(ctx, projectID, zone, req, currentToken)
		}
		resp, err := util.RetryGCECall(ctx, apiCall)
		if err != nil {
			return zeroTopologies, &util.APICallError{Err: fmt.Errorf("failed to query formability in zone %q: %w", zone, err)}
		}
		if resp == nil {
			break
		}
		if len(resp.Items) > 0 {
			allItems = append(allItems, resp.Items...)
		}
		if resp.NextPageToken == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	topologiesInfo := make(map[string]cache.AcceleratorTopologyInfo)
	for _, pf := range allItems {
		if pf == nil {
			continue
		}
		if pf.PartitionId == "" {
			if pf.Subblock == "" && (pf.Status == nil || pf.Status.Error == nil) {
				continue
			}
			errDetail := formatFormabilityError(pf.Status)
			if errDetail == "" {
				if pf.Status != nil && pf.Status.InstanceState != "" {
					errDetail = fmt.Sprintf("missing partitionId (instanceState=%s)", pf.Status.InstanceState)
				} else {
					errDetail = "missing partitionId"
				}
			}
			return zeroTopologies, &util.APICallError{
				Err: fmt.Errorf("formability error for subblock %q in zone %q: %s", pf.Subblock, zone, errDetail),
			}
		}

		if _, ok := allowedPartitions[pf.PartitionId]; !ok {
			continue
		}

		if pf.Status != nil && pf.Status.Error != nil {
			errDetail := formatFormabilityError(pf.Status)
			if errDetail == "" {
				errDetail = "unknown formability error"
			}
			return zeroTopologies, &util.APICallError{
				Err: fmt.Errorf("formability error for partition %q (subblock %q) in zone %q: %s", pf.PartitionId, pf.Subblock, zone, errDetail),
			}
		}

		topologiesInfo[pf.PartitionId] = buildAcceleratorTopologyInfo(pf)
	}

	return cache.AcceleratorTopologies{
		MigName:        igmName,
		TopologiesInfo: topologiesInfo,
	}, nil
}

func buildAcceleratorTopologyInfo(pf *previewcompute.PartitionFormability) cache.AcceleratorTopologyInfo {
	healthStatus := cache.MIGHealthStatusUnknown
	var partState cache.MIGPartitionState
	var sliceID string
	var instancesHealth string

	if pf.Status != nil {
		switch pf.Status.InfrastructureHealth {
		case services.AIRInfrastructureHealthHealthy:
			healthStatus = cache.MIGHealthStatusHealthy
		case services.AIRInfrastructureHealthDegraded:
			healthStatus = cache.MIGHealthStatusDegraded
		case services.AIRInfrastructureHealthUnhealthy:
			healthStatus = cache.MIGHealthStatusUnhealthy
		case services.AIRInfrastructureHealthUnspecified, "":
			healthStatus = cache.MIGHealthStatusUnknown
		default:
			healthStatus = cache.MIGHealthStatusUnknown
		}

		instancesHealth = pf.Status.InstanceState
		switch pf.Status.InstanceState {
		case services.AIRInstanceStateRunning, "":
			// Instances are running (or omitted); preserve mapped infrastructure health.
		case services.AIRInstanceStateUnspecified:
			if healthStatus != cache.MIGHealthStatusUnhealthy {
				healthStatus = cache.MIGHealthStatusUnknown
			}
		case services.AIRInstanceStateNotReady:
			healthStatus = cache.MIGHealthStatusUnhealthy
		default:
			healthStatus = cache.MIGHealthStatusUnhealthy
		}

		switch pf.Status.UsageState {
		case services.AIRUsageStateInUse:
			partState = cache.MIGPartitionStateActive
		case services.AIRUsageStateFree:
			partState = cache.MIGPartitionStateInactive
		case services.AIRUsageStateUnspecified, "":
			partState = ""
		default:
			partState = cache.MIGPartitionState(pf.Status.UsageState)
		}

		if pf.Status.AcceleratorInterconnect != "" {
			parts := strings.Split(pf.Status.AcceleratorInterconnect, "/")
			sliceID = parts[len(parts)-1]
		}
	}

	return cache.AcceleratorTopologyInfo{
		AcceleratorTopology:             pf.AcceleratorTopology,
		AcceleratorTopologyHealthStatus: healthStatus,
		AcceleratorTopologyState:        partState,
		SliceID:                         sliceID,
		InstancesHealth:                 instancesHealth,
	}
}

func formatFormabilityError(status *previewcompute.PartitionFormabilityStatus) string {
	if status == nil || status.Error == nil {
		return ""
	}
	var details []string
	for _, e := range status.Error.Errors {
		if e == nil || (e.Code == "" && e.Message == "") {
			continue
		}
		switch {
		case e.Code != "" && e.Message != "":
			details = append(details, fmt.Sprintf("%s: %s", e.Code, e.Message))
		case e.Code != "":
			details = append(details, e.Code)
		default:
			details = append(details, e.Message)
		}
	}
	return strings.Join(details, "; ")
}
