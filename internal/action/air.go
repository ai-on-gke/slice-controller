// Copyright 2026 Google LLC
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

package action

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/klog/v2"
	slicev1beta1 "slice-controller/api/v1beta1"
	"slice-controller/internal/action/gcehelper"
	"slice-controller/internal/cache"
	"slice-controller/internal/util"
)

const (
	CreateAcceleratorInterconnectStepName = "CreateAcceleratorInterconnect"
	DeleteAcceleratorInterconnectStepName = "DeleteAcceleratorInterconnect"
)

// ResolveSliceZone resolves the GCE zone for an AIR-backed Slice.
// It first checks the stamped "accelerator.gke.io/interconnect-zone" annotation,
// and otherwise resolves the zone from the slice's target partitions in RelationalCache.
// It never guesses a zone from cluster location or region.
func ResolveSliceZone(rc cache.SliceRelationalCache, slice *slicev1beta1.Slice) (string, error) {
	if slice == nil {
		return "", fmt.Errorf("cannot resolve GCE zone for nil slice")
	}
	if slice.Annotations != nil {
		if zone := slice.Annotations[util.AIRInterconnectZoneAnnotationKey]; zone != "" {
			return zone, nil
		}
	}
	if rc != nil {
		partIDs := slice.Spec.PartitionIds
		if len(partIDs) == 0 && slice.Annotations != nil {
			if raw := slice.Annotations[util.SubsliceProvisionedPartitionAnnotation]; raw != "" {
				partIDs = strings.Split(raw, ",")
			}
		}
		if len(partIDs) == 0 {
			if info, exists := rc.GetSliceInfo(slice.Name); exists && len(info.PartitionIDs) > 0 {
				partIDs = info.PartitionIDs
			}
		}
		var resolvedZone string
		for _, partID := range partIDs {
			migInfo, exists := rc.GetMIGByPartitionID(partID)
			if !exists {
				continue
			}
			_, zone, err := util.ParseMigDetails(migInfo.Name)
			if err != nil || zone == "" {
				continue
			}
			if resolvedZone == "" {
				resolvedZone = zone
			} else if resolvedZone != zone {
				return "", fmt.Errorf("partitions for slice %s span multiple zones (%s and %s)", slice.Name, resolvedZone, zone)
			}
		}
		if resolvedZone != "" {
			return resolvedZone, nil
		}
	}
	return "", fmt.Errorf("failed to resolve GCE zone for slice %s: missing %s annotation and partition-to-MIG mapping in cache", slice.Name, util.AIRInterconnectZoneAnnotationKey)
}

// CreateAcceleratorInterconnectStep dispatches acceleratorInterconnects.insert for an AIR-backed Slice.
type CreateAcceleratorInterconnectStep struct {
	Client      gcehelper.GCEClient
	ProjectID   string
	ClusterHash string
}

func (s *CreateAcceleratorInterconnectStep) Name() string {
	return CreateAcceleratorInterconnectStepName
}

func (s *CreateAcceleratorInterconnectStep) Do(ctx context.Context, slice *slicev1beta1.Slice) error {
	_, zone, err := util.GetAIRInterconnectIdentity(slice)
	if err != nil {
		return err
	}
	logger := klog.FromContext(ctx).WithValues("slice", slice.Name, "project", s.ProjectID, "zone", zone)
	logger.Info("Creating AcceleratorInterconnect")
	return s.Client.CreateAcceleratorInterconnect(ctx, s.ProjectID, zone, slice, s.ClusterHash)
}

// NewFormAirSliceAction creates an action to form an AIR-backed Slice (sub-slice or super-slice).
func NewFormAirSliceAction(
	client gcehelper.GCEClient,
	projectID, clusterHash string,
) util.Action {
	return &StepActions{
		steps: []util.Step{
			&CreateAcceleratorInterconnectStep{
				Client:      client,
				ProjectID:   projectID,
				ClusterHash: clusterHash,
			},
		},
	}
}

// DeleteAcceleratorInterconnectStep dispatches acceleratorInterconnects.delete for an AIR-backed Slice.
type DeleteAcceleratorInterconnectStep struct {
	Client           gcehelper.GCEClient
	ProjectID        string
	Zone             string
	InterconnectName string
}

func (s *DeleteAcceleratorInterconnectStep) Name() string {
	return DeleteAcceleratorInterconnectStepName
}

func (s *DeleteAcceleratorInterconnectStep) Do(ctx context.Context, slice *slicev1beta1.Slice) error {
	logger := klog.FromContext(ctx).WithValues("slice", slice.Name, "project", s.ProjectID, "zone", s.Zone, "interconnect", s.InterconnectName)
	logger.Info("Deleting AcceleratorInterconnect")
	return s.Client.DeleteAcceleratorInterconnect(
		ctx, s.ProjectID, s.Zone, s.InterconnectName,
		slice.UID, slice.Status.ObservedGeneration, util.GetRetryAttempt(slice),
	)
}

// NewDeformAirSliceAction creates an action to deform/delete an AIR-backed Slice using its resolved interconnect identity.
func NewDeformAirSliceAction(
	client gcehelper.GCEClient,
	projectID, zone, interconnectName string,
) util.Action {
	return &StepActions{
		steps: []util.Step{
			&DeleteAcceleratorInterconnectStep{
				Client:           client,
				ProjectID:        projectID,
				Zone:             zone,
				InterconnectName: interconnectName,
			},
		},
	}
}
