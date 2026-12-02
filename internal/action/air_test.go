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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	slicev1beta1 "slice-controller/api/v1beta1"
	"slice-controller/internal/cache"
	"slice-controller/internal/mocks"
	"slice-controller/internal/util"
)

func TestResolveSliceZone(t *testing.T) {
	t.Parallel()

	t.Run("returns error for nil slice", func(t *testing.T) {
		t.Parallel()
		_, err := ResolveSliceZone(nil, nil)
		require.Error(t, err)
	})

	t.Run("prefers stamped interconnect-zone annotation on cold cache", func(t *testing.T) {
		t.Parallel()
		slice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name: "air-slice",
				Annotations: map[string]string{
					util.AIRInterconnectZoneAnnotationKey: "us-east1-b",
				},
			},
		}
		zone, err := ResolveSliceZone(nil, slice)
		require.NoError(t, err)
		assert.Equal(t, "us-east1-b", zone)
	})

	t.Run("resolves zone from Spec.PartitionIds in relational cache", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		mockRC := mocks.NewMockSliceRelationalCache(ctrl)
		mockRC.EXPECT().GetMIGByPartitionID("p1").Return(cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/proj/zones/us-east1-c/instanceGroupManagers/mig-1",
		}, true)
		mockRC.EXPECT().GetMIGByPartitionID("p2").Return(cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/proj/zones/us-east1-c/instanceGroupManagers/mig-2",
		}, true)

		slice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{Name: "air-slice"},
			Spec: slicev1beta1.SliceSpec{
				PartitionIds: []string{"p1", "p2"},
			},
		}
		zone, err := ResolveSliceZone(mockRC, slice)
		require.NoError(t, err)
		assert.Equal(t, "us-east1-c", zone)
	})

	t.Run("falls back to SliceInfo in relational cache when Spec.PartitionIds is empty", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		mockRC := mocks.NewMockSliceRelationalCache(ctrl)
		mockRC.EXPECT().GetSliceInfo("air-slice").Return(cache.SliceInfo{
			Name:         "air-slice",
			PartitionIDs: []string{"p-cached"},
		}, true)
		mockRC.EXPECT().GetMIGByPartitionID("p-cached").Return(cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/proj/zones/europe-west4-b/instanceGroupManagers/mig-1",
		}, true)

		slice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{Name: "air-slice"},
		}
		zone, err := ResolveSliceZone(mockRC, slice)
		require.NoError(t, err)
		assert.Equal(t, "europe-west4-b", zone)
	})

	t.Run("returns error when partitions span multiple zones", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		mockRC := mocks.NewMockSliceRelationalCache(ctrl)
		mockRC.EXPECT().GetMIGByPartitionID("p1").Return(cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/proj/zones/us-east1-b/instanceGroupManagers/mig-1",
		}, true)
		mockRC.EXPECT().GetMIGByPartitionID("p2").Return(cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/proj/zones/us-east1-c/instanceGroupManagers/mig-2",
		}, true)

		slice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{Name: "air-slice"},
			Spec: slicev1beta1.SliceSpec{
				PartitionIds: []string{"p1", "p2"},
			},
		}
		_, err := ResolveSliceZone(mockRC, slice)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "span multiple zones")
	})

	t.Run("returns error on cold cache when annotation is missing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		mockRC := mocks.NewMockSliceRelationalCache(ctrl)
		mockRC.EXPECT().GetMIGByPartitionID("p1").Return(cache.MIGInfo{}, false)

		slice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{Name: "air-slice"},
			Spec: slicev1beta1.SliceSpec{
				PartitionIds: []string{"p1"},
			},
		}
		_, err := ResolveSliceZone(mockRC, slice)
		require.Error(t, err)
		assert.Contains(t, err.Error(), util.AIRInterconnectZoneAnnotationKey)
	})
}

func TestNewFormAirSliceAction(t *testing.T) {
	t.Parallel()

	t.Run("dispatches CreateAcceleratorInterconnect using stamped zone annotation", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		mockGCE := mocks.NewMockGCEClient(ctrl)

		slice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name: "air-slice",
				Annotations: map[string]string{
					util.AIRInterconnectNameAnnotationKey: "air-slice-hash",
					util.AIRInterconnectZoneAnnotationKey: "us-east1-b",
				},
			},
		}

		mockGCE.EXPECT().
			CreateAcceleratorInterconnect(gomock.Any(), "proj-1", "us-east1-b", slice, "hash").
			Return(nil)

		act := NewFormAirSliceAction(mockGCE, "proj-1", "hash")
		require.Len(t, act.Steps(), 1)
		assert.Equal(t, CreateAcceleratorInterconnectStepName, act.Steps()[0].Name())
		require.NoError(t, act.Steps()[0].Do(context.Background(), slice))
	})

	t.Run("returns error without calling GCE when annotations are missing", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		mockGCE := mocks.NewMockGCEClient(ctrl)

		slice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{Name: "air-slice"},
		}

		act := NewFormAirSliceAction(mockGCE, "proj-1", "hash")
		err := act.Steps()[0].Do(context.Background(), slice)
		require.Error(t, err)
		assert.Contains(t, err.Error(), util.AIRInterconnectZoneAnnotationKey)
	})
}

func TestNewDeformAirSliceAction(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mockGCE := mocks.NewMockGCEClient(ctrl)

	slice := &slicev1beta1.Slice{
		ObjectMeta: metav1.ObjectMeta{
			Name: "air-slice",
			UID:  "uid-123",
			Annotations: map[string]string{
				util.RetryAttemptAnnotationKey: "2",
			},
		},
		Status: slicev1beta1.SliceStatus{
			ObservedGeneration: 3,
		},
	}

	mockGCE.EXPECT().
		DeleteAcceleratorInterconnect(gomock.Any(), "proj-1", "us-east1-b", "air-slice-hash", slice.UID, int64(3), 2).
		Return(nil)

	act := NewDeformAirSliceAction(mockGCE, "proj-1", "us-east1-b", "air-slice-hash")
	require.Len(t, act.Steps(), 1)
	assert.Equal(t, DeleteAcceleratorInterconnectStepName, act.Steps()[0].Name())
	require.NoError(t, act.Steps()[0].Do(context.Background(), slice))
}
