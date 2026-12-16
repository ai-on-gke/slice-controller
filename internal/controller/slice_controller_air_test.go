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
	"time"

	"github.com/golang/mock/gomock"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	betacompute "google.golang.org/api/compute/v0.beta"
	previewcompute "google.golang.org/api/compute/v1.preview"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	slicev1beta1 "slice-controller/api/v1beta1"
	"slice-controller/internal/action"
	"slice-controller/internal/cache"
	"slice-controller/internal/mocks"
	"slice-controller/internal/util"
)

var _ = Describe("AIR Slice Reconciliation", func() {
	var (
		mockCtrl            *gomock.Controller
		mockComputeService  *mocks.MockComputeServiceInterface
		mockRelationalCache *mocks.MockSliceRelationalCache
		mockKubeHelper      *mocks.MockClient
		mockGCEHelper       *mocks.MockGCEClient
		reconciler          *SliceReconciler
	)

	BeforeEach(func() {
		mockCtrl = gomock.NewController(GinkgoT())
		mockComputeService = mocks.NewMockComputeServiceInterface(mockCtrl)
		mockRelationalCache = mocks.NewMockSliceRelationalCache(mockCtrl)
		mockKubeHelper = mocks.NewMockClient(mockCtrl)
		mockGCEHelper = mocks.NewMockGCEClient(mockCtrl)

		reconciler = &SliceReconciler{
			Client:                             k8sClient,
			Scheme:                             k8sClient.Scheme(),
			ComputeService:                     mockComputeService,
			KubeHelper:                         mockKubeHelper,
			GCEHelper:                          mockGCEHelper,
			SliceEngine:                        action.NewEngine(),
			RelationalCache:                    mockRelationalCache,
			ProjectNumber:                      "test-project",
			Location:                           "test-location",
			ClusterHash:                        "test-cluster-hash",
			EnableSubSlicing:                   true,
			UseAcceleratorInterconnectResource: true,
			SupportedAIRAccelerators:           map[string]bool{string(slicev1beta1.TypeTpu7x): true},
		}
	})

	AfterEach(func() {
		mockCtrl.Finish()
	})

	It("should resolve and stamp air annotation during initialization through Reconcile when AIR is enabled", func() {
		testSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-stamp-init",
				Namespace: "default",
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p1"},
			},
		}
		Expect(reconciler.getProvisioningBackend(testSlice)).To(Equal(util.ProvisioningBackendAIR))
		Expect(reconciler.isAIRSlice(testSlice)).To(BeTrue())

		existingUnannotatedDSSlice := testSlice.DeepCopy()
		existingUnannotatedDSSlice.Status.Conditions = []metav1.Condition{
			{
				Type:   slicev1beta1.SliceStateConditionType,
				Status: metav1.ConditionUnknown,
				Reason: util.SliceNotCreated,
			},
		}
		Expect(reconciler.getProvisioningBackend(existingUnannotatedDSSlice)).To(Equal(util.ProvisioningBackendDS))
		Expect(reconciler.isAIRSlice(existingUnannotatedDSSlice)).To(BeFalse())

		now := metav1.Now()
		deletingUnannotatedSlice := testSlice.DeepCopy()
		deletingUnannotatedSlice.ObjectMeta.DeletionTimestamp = &now
		Expect(reconciler.getProvisioningBackend(deletingUnannotatedSlice)).To(Equal(util.ProvisioningBackendDS))

		Expect(k8sClient.Create(ctx, testSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: testSlice.Name, Namespace: "default"}}
		defer func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, testSlice)
		}()

		// Reconcile 1: stamps finalizer and provisioning-backend annotation
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(controllerutil.ContainsFinalizer(fetched, sliceFinalizerName)).To(BeTrue())
		Expect(fetched.Annotations[util.ProvisioningBackendAnnotationKey]).To(Equal(util.ProvisioningBackendAIR))

		// Reconcile 2: initializes SliceState condition to SliceNotCreated and ObservedGeneration
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(util.SliceNotCreated))
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))
	})

	It("should drive full AIR lifecycle through Reconcile: init, preflight, stamp name/zone, form, backfill on cold cache, and delete with 404 barrier", func() {
		airSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-lifecycle",
				Namespace: "default",
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-1"},
			},
		}
		Expect(k8sClient.Create(ctx, airSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: airSlice.Name, Namespace: "default"}}
		defer func() {
			_ = k8sClient.Delete(ctx, airSlice)
		}()

		// Use a zone in a region that has no "-a" zone (us-east1-b) to prove there is no "-a" guessing.
		migInfo := cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/test-mig",
			Nodes: map[string]*cache.NodeInfo{
				"node-1": {
					Name:               "node-1",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-1"},
					},
				},
				"node-2": {
					Name:               "node-2",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-1"},
					},
				},
			},
		}
		expectedInterconnectName := util.GetResourceName(airSlice.Name, reconciler.ClusterHash)
		mockRelationalCache.EXPECT().GetBlockID(gomock.Any()).Return("block-1", true).AnyTimes()

		// Pass 1: Reconcile initializes finalizer + provisioning-backend annotation
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		// Pass 2: Reconcile initializes SliceState=SliceNotCreated
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		// Pass 3: Reconcile runs cacheSyncUpAir -> handlePreflightChecks -> handleAirSliceFormation
		// GetMIGByPartitionID is called twice here (once in preflight, once in ResolveSliceZone before stamping).
		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockRelationalCache.EXPECT().GetMIGByPartitionID("p-air-1").Return(migInfo, true).Times(2)
		mockRelationalCache.EXPECT().AddSlice(airSlice.Name, []string{"p-air-1"}, "2x2x2").Return(nil).Times(1)
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			DoAndReturn(func(ctx context.Context, projectID, zone string, s *slicev1beta1.Slice, clusterHash string) error {
				persisted := &slicev1beta1.Slice{}
				Expect(k8sClient.Get(ctx, req.NamespacedName, persisted)).To(Succeed())
				Expect(persisted.Annotations[util.AIRInterconnectNameAnnotationKey]).To(Equal(expectedInterconnectName))
				Expect(persisted.Annotations[util.AIRInterconnectZoneAnnotationKey]).To(Equal("us-east1-b"))
				return nil
			}).Times(1)
		expectActivatingAirAfterInsert(mockGCEHelper, req.NamespacedName)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Annotations[util.AIRInterconnectNameAnnotationKey]).To(Equal(expectedInterconnectName))
		Expect(fetched.Annotations[util.AIRInterconnectZoneAnnotationKey]).To(Equal("us-east1-b"))
		cond := meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Reason).To(Equal(string(util.MMIGHealthStatusActivating)))

		// Pass 4: Promote to ACTIVE and simulate cold cache (!hasEntry) -> Reconcile exercises cacheSyncUpAir backfill + node labeling
		_, err = util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionTrue, string(util.MMIGHealthStatusActive), "", nil)
		Expect(err).NotTo(HaveOccurred())

		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName).
			Return(&previewcompute.AcceleratorInterconnect{
				Name:                expectedInterconnectName,
				AcceleratorTopology: "2x2x2",
				Params: &previewcompute.AcceleratorInterconnectParams{
					CapacityPool: &previewcompute.CapacityPool{PartitionIds: []string{"p-air-1"}},
				},
			}, nil).Times(1)
		// AddSlice called once by cacheSyncUpAir backfill and once by handleAirSliceFormation active branch
		mockRelationalCache.EXPECT().AddSlice(airSlice.Name, []string{"p-air-1"}, "2x2x2").Return(nil).Times(2)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-1"}, gomock.Any(), true).Return(false, nil).Times(1)
		mockKubeHelper.EXPECT().LabelNodeGroup(gomock.Any(), gomock.Any(), "p-air-1").Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		nodeLabeledCond := meta.FindStatusCondition(fetched.Status.Conditions, util.NodeLabeled)
		Expect(nodeLabeledCond).NotTo(BeNil())
		Expect(nodeLabeledCond.Status).To(Equal(metav1.ConditionTrue))

		// Pass 5: Delete Slice on a cold partition->MIG cache (using stamped zone + interconnectName through Reconcile)
		Expect(k8sClient.Delete(ctx, fetched)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{Name: airSlice.Name}, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-1"}, gomock.Any(), false).Return(false, nil).Times(1)
		mockKubeHelper.EXPECT().UnlabelNodeGroup(gomock.Any(), gomock.Any(), "p-air-1").Return(nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName).
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        expectedInterconnectName,
				Description: string(airSlice.UID),
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusActive),
				},
			}, nil).Times(1)
		mockGCEHelper.EXPECT().DeleteAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName, gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(2 * time.Second))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		cond = meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(cond.Reason).To(Equal(string(util.MMIGHealthStatusDeactivating)))

		// Pass 6: 404 Optical Barrier Polling via Reconcile (1st poll: DEACTIVATING in GCE -> backoff requeue; 2nd poll: nil/404 -> remove finalizer)
		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{Name: airSlice.Name}, true).Times(2)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-1"}, gomock.Any(), false).Return(true, nil).Times(2)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName).
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        expectedInterconnectName,
				Description: string(airSlice.UID),
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusDeactivating),
				},
			}, nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">=", 4*time.Second))

		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName).
			Return(nil, nil).Times(1)
		mockRelationalCache.EXPECT().DeleteSlice(airSlice.Name).Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		err = k8sClient.Get(ctx, req.NamespacedName, fetched)
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("should handle cacheSyncUpAir ACTIVATING->404 failed insert, operation error extraction, and retry-attempt increment", func() {
		airSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-cachesync",
				Namespace: "default",
				Finalizers: []string{
					sliceFinalizerName,
				},
				Annotations: map[string]string{
					util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
					util.AIRInterconnectNameAnnotationKey: "test-air-cachesync-hash",
					util.AIRInterconnectZoneAnnotationKey: "us-east1-b",
					util.SubsliceLastOpAnnotation:         "op-insert-rolled-back",
				},
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-sync"},
			},
		}
		Expect(k8sClient.Create(ctx, airSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: airSlice.Name, Namespace: "default"}}
		defer func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, airSlice)
		}()

		// 1. ACTIVATING slice absent in GCE (!hasEntry && reason == ACTIVATING):
		// cacheSyncUpAir treats ACTIVATING -> 404 as a failed insert (rolled back by GCE),
		// reads GetZonalOperation via SubsliceLastOpAnnotation, and patches SliceCreationFailed with the operation error.
		_, err := util.PatchSliceCondition(ctx, k8sClient, airSlice, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, string(util.MMIGHealthStatusActivating), "", nil)
		Expect(err).NotTo(HaveOccurred())

		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-cachesync-hash").
			Return(nil, nil).Times(1)
		mockGCEHelper.EXPECT().GetZonalOperation(gomock.Any(), "test-project", "us-east1-b", "op-insert-rolled-back").
			Return(&betacompute.Operation{
				Name:   "op-insert-rolled-back",
				Status: util.OperationDone,
				Error: &betacompute.OperationError{
					Errors: []*betacompute.OperationErrorErrors{
						{Code: "FORMATION_TIMEOUT", Message: "slice formation timed out"},
					},
				},
			}, nil).Times(1)

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		cond, found := util.FindSliceCondition(fetched, slicev1beta1.SliceStateConditionType)
		Expect(found).To(BeTrue())
		Expect(cond.Reason).To(Equal(util.SliceCreationFailed))
		Expect(cond.Message).To(ContainSubstring("operation op-insert-rolled-back failed: {Code: FORMATION_TIMEOUT, Message: slice formation timed out}"))

		// 2. SliceCreationFailed with stale cache entry (hasEntry == true):
		// cacheSyncUpAir queries GCE, sees 404 (nil), and evicts the slice from RelationalCache.
		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{Name: airSlice.Name}, true).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-cachesync-hash").
			Return(nil, nil).Times(1)
		mockRelationalCache.EXPECT().DeleteSlice(airSlice.Name).Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		// 3. SliceCreationFailed without cache entry (hasEntry == false):
		// cacheSyncUpAir skips GCE lookup completely.
		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		// 4. Enable retry on the failed async insert: handleAirSliceFormation increments retry-attempt,
		// clears the old SubsliceLastOpAnnotation before calling CreateAcceleratorInterconnect, and persists the new operation name.
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		patchRetry := client.MergeFrom(fetched.DeepCopy())
		fetched.Annotations[util.RetryAnnotation] = util.EnableRetryAnnotation
		Expect(k8sClient.Patch(ctx, fetched, patchRetry)).To(Succeed())

		migInfo := cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/mig-air-sync",
			Nodes: map[string]*cache.NodeInfo{
				"node-1": {
					Name:               "node-1",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-sync"},
					},
				},
				"node-2": {
					Name:               "node-2",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-sync"},
					},
				},
			},
		}
		mockRelationalCache.EXPECT().GetSliceInfo(airSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockRelationalCache.EXPECT().GetMIGByPartitionID("p-air-sync").Return(migInfo, true).AnyTimes()
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			DoAndReturn(func(_ context.Context, _, _ string, s *slicev1beta1.Slice, _ string) error {
				Expect(util.GetRetryAttempt(s)).To(Equal(1))
				Expect(s.Annotations[util.SubsliceLastOpAnnotation]).To(BeEmpty())
				s.Annotations[util.SubsliceLastOpAnnotation] = "op-insert-retry-1"
				return nil
			}).Times(1)
		expectActivatingAirAfterInsert(mockGCEHelper, req.NamespacedName)
		mockRelationalCache.EXPECT().AddSlice(airSlice.Name, []string{"p-air-sync"}, "2x2x2").Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(string(util.MMIGHealthStatusActivating)))
		Expect(fetched.Annotations[util.RetryAttemptAnnotationKey]).To(Equal("1"))
		Expect(fetched.Annotations[util.SubsliceLastOpAnnotation]).To(Equal("op-insert-retry-1"))
	})

	It("should handle AIR insert operation outcomes like sub-slice formation: failure backs off, timeout uses real-time state", func() {
		newAirSlice := func(name string) (*slicev1beta1.Slice, reconcile.Request) {
			s := &slicev1beta1.Slice{
				ObjectMeta: metav1.ObjectMeta{
					Name:       name,
					Namespace:  "default",
					Finalizers: []string{sliceFinalizerName},
					Annotations: map[string]string{
						util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
						util.AIRInterconnectNameAnnotationKey: name + "-hash",
						util.AIRInterconnectZoneAnnotationKey: "us-east1-b",
						util.RetryAnnotation:                  util.EnableRetryAnnotation,
					},
				},
				Spec: slicev1beta1.SliceSpec{
					Type:         slicev1beta1.TypeTpu7x,
					Topology:     "2x2x2",
					PartitionIds: []string{"p-" + name},
				},
			}
			Expect(k8sClient.Create(ctx, s)).To(Succeed())
			DeferCleanup(func() {
				fetched := &slicev1beta1.Slice{}
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(s), fetched); err == nil {
					patch := client.MergeFrom(fetched.DeepCopy())
					controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
					_ = k8sClient.Patch(ctx, fetched, patch)
				}
				_ = k8sClient.Delete(ctx, s)
			})
			// A previous attempt failed, so the retry annotation drives a new formation.
			_, err := util.PatchSliceCondition(ctx, k8sClient, s, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse, util.SliceCreationFailed, "previous attempt failed", nil)
			Expect(err).NotTo(HaveOccurred())
			migInfo := cache.MIGInfo{
				Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/mig-" + name,
				Nodes: map[string]*cache.NodeInfo{
					"node-1": {Name: "node-1", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-" + name}}},
					"node-2": {Name: "node-2", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-" + name}}},
				},
			}
			mockRelationalCache.EXPECT().GetSliceInfo(name).Return(cache.SliceInfo{}, false).AnyTimes()
			mockRelationalCache.EXPECT().GetMIGByPartitionID("p-"+name).Return(migInfo, true).AnyTimes()
			return s, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(s)}
		}
		mockRelationalCache.EXPECT().GetBlockID(gomock.Any()).Return("block-1", true).AnyTimes()

		By("insert operation failure: SliceCreationFailed, retry-attempt incremented, error returned for backoff")
		failed, failedReq := newAirSlice("air-op-failed")
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			DoAndReturn(func(_ context.Context, _, _ string, _ *slicev1beta1.Slice, _ string) error {
				// A retry must not flip SliceCreationFailed -> ACTIVATING: that Reason change would re-enqueue the
				// Slice immediately and bypass the retry backoff.
				persisted := &slicev1beta1.Slice{}
				Expect(k8sClient.Get(ctx, failedReq.NamespacedName, persisted)).To(Succeed())
				Expect(util.FindStateCondition(persisted)).To(Equal(util.SliceCreationFailed))
				return &util.OperationError{Err: &util.GCEOperationFailureError{
					OperationName: "op-conflict",
					Details:       []util.GCEErrorDetail{{Code: "INVALID_FIELD_VALUE", Message: "Instance 'node-1' is already attached to accelerator interconnect 'other-air'."}},
				}}
			}).Times(1)
		mockRelationalCache.EXPECT().AddSlice(failed.Name, gomock.Any(), gomock.Any()).Times(0)

		_, err := reconciler.Reconcile(ctx, failedReq)
		Expect(err).To(HaveOccurred())
		var opErr *util.OperationError
		Expect(errors.As(err, &opErr)).To(BeTrue())
		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, failedReq.NamespacedName, fetched)).To(Succeed())
		cond, _ := util.FindSliceCondition(fetched, slicev1beta1.SliceStateConditionType)
		Expect(cond.Reason).To(Equal(util.SliceCreationFailed))
		Expect(cond.Message).To(ContainSubstring("already attached to accelerator interconnect"))
		Expect(fetched.Annotations[util.RetryAttemptAnnotationKey]).To(Equal("1"))

		By("insert operation timeout with interconnect still ACTIVATING: slice is ACTIVATING and added to the cache")
		slow, slowReq := newAirSlice("air-op-slow")
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			DoAndReturn(func(_ context.Context, _, _ string, s *slicev1beta1.Slice, _ string) error {
				s.Annotations[util.SubsliceLastOpAnnotation] = "op-slow"
				return &util.OperationError{Err: fmt.Errorf("failed waiting: %w", &util.TimeoutError{Message: "timed out waiting for operation op-slow"})}
			}).Times(1)
		expectActivatingAirAfterInsert(mockGCEHelper, slowReq.NamespacedName)
		mockRelationalCache.EXPECT().AddSlice(slow.Name, []string{"p-air-op-slow"}, "2x2x2").Return(nil).Times(1)

		_, err = reconciler.Reconcile(ctx, slowReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, slowReq.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(string(util.MMIGHealthStatusActivating)))
		Expect(fetched.Annotations[util.SubsliceLastOpAnnotation]).To(Equal("op-slow"))

		By("insert operation timeout with interconnect absent: SliceCreationFailed and not added to the cache")
		gone, goneReq := newAirSlice("air-op-gone")
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			Return(&util.OperationError{Err: fmt.Errorf("failed waiting: %w", &util.TimeoutError{Message: "timed out"})}).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "air-op-gone-hash").Return(nil, nil).Times(1)
		mockRelationalCache.EXPECT().AddSlice(gone.Name, gomock.Any(), gomock.Any()).Times(0)

		_, err = reconciler.Reconcile(ctx, goneReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, goneReq.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(util.SliceCreationFailed))
	})

	It("should surface ACTIVATING before the insert and hand a Slice deleted during the insert over to deletion without labeling", func() {
		origInterval := airDeletionWatchInterval
		airDeletionWatchInterval = 20 * time.Millisecond
		DeferCleanup(func() { airDeletionWatchInterval = origInterval })

		newAirSlice := func(name string) reconcile.Request {
			s := &slicev1beta1.Slice{
				ObjectMeta: metav1.ObjectMeta{
					Name:       name,
					Namespace:  "default",
					Finalizers: []string{sliceFinalizerName},
					Annotations: map[string]string{
						util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
						util.AIRInterconnectNameAnnotationKey: name + "-hash",
						util.AIRInterconnectZoneAnnotationKey: "us-east1-b",
					},
				},
				Spec: slicev1beta1.SliceSpec{
					Type:         slicev1beta1.TypeTpu7x,
					Topology:     "2x2x2",
					PartitionIds: []string{"p-" + name},
				},
			}
			Expect(k8sClient.Create(ctx, s)).To(Succeed())
			DeferCleanup(func() {
				fetched := &slicev1beta1.Slice{}
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(s), fetched); err == nil {
					patch := client.MergeFrom(fetched.DeepCopy())
					controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
					_ = k8sClient.Patch(ctx, fetched, patch)
				}
				_ = k8sClient.Delete(ctx, s)
			})
			_, err := util.PatchSliceCondition(ctx, k8sClient, s, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, util.SliceNotCreated, "", nil)
			Expect(err).NotTo(HaveOccurred())
			migInfo := cache.MIGInfo{
				Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/mig-" + name,
				Nodes: map[string]*cache.NodeInfo{
					"node-1": {Name: "node-1", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-" + name}}},
					"node-2": {Name: "node-2", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-" + name}}},
				},
			}
			mockRelationalCache.EXPECT().GetSliceInfo(name).Return(cache.SliceInfo{}, false).AnyTimes()
			mockRelationalCache.EXPECT().GetMIGByPartitionID("p-"+name).Return(migInfo, true).AnyTimes()
			return reconcile.Request{NamespacedName: client.ObjectKeyFromObject(s)}
		}
		mockRelationalCache.EXPECT().GetBlockID(gomock.Any()).Return("block-1", true).AnyTimes()
		// Nodes must never be labeled for a Slice that is being deleted.
		mockKubeHelper.EXPECT().LabelNodeGroup(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		By("ACTIVATING is persisted before the insert is issued")
		activatingReq := newAirSlice("air-activating-first")
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			DoAndReturn(func(_ context.Context, _, _ string, _ *slicev1beta1.Slice, _ string) error {
				persisted := &slicev1beta1.Slice{}
				Expect(k8sClient.Get(ctx, activatingReq.NamespacedName, persisted)).To(Succeed())
				cond, found := util.FindSliceCondition(persisted, slicev1beta1.SliceStateConditionType)
				Expect(found).To(BeTrue())
				Expect(cond.Reason).To(Equal(string(util.MMIGHealthStatusActivating)))
				Expect(cond.Status).To(Equal(metav1.ConditionUnknown))
				Expect(cond.Message).To(Equal(util.SliceFormationInProgress))
				return nil
			}).Times(1)
		expectActivatingAirAfterInsert(mockGCEHelper, activatingReq.NamespacedName)
		mockRelationalCache.EXPECT().AddSlice("air-activating-first", []string{"p-air-activating-first"}, "2x2x2").Return(nil).Times(1)

		res, err := reconciler.Reconcile(ctx, activatingReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		By("deletion during the in-flight insert cancels the wait and hands over to deletion")
		deletedReq := newAirSlice("air-deleted-in-flight")
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			DoAndReturn(func(insertCtx context.Context, _, _ string, s *slicev1beta1.Slice, _ string) error {
				s.Annotations[util.SubsliceLastOpAnnotation] = "op-in-flight"
				toDelete := &slicev1beta1.Slice{}
				Expect(k8sClient.Get(ctx, deletedReq.NamespacedName, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())
				select {
				case <-insertCtx.Done():
					return &util.OperationError{Err: fmt.Errorf("failed waiting for operation op-in-flight: %w", insertCtx.Err())}
				case <-time.After(10 * time.Second):
					Fail("insert wait was not cancelled after the Slice was deleted")
					return nil
				}
			}).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "air-deleted-in-flight-hash").Times(0)
		mockRelationalCache.EXPECT().AddSlice("air-deleted-in-flight", gomock.Any(), gomock.Any()).Times(0)

		start := time.Now()
		res, err = reconciler.Reconcile(ctx, deletedReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Requeue).To(BeTrue())
		Expect(time.Since(start)).To(BeNumerically("<", 5*time.Second))
		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, deletedReq.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(util.FindStateCondition(fetched)).To(Equal(string(util.MMIGHealthStatusActivating)))
		Expect(fetched.Annotations[util.SubsliceLastOpAnnotation]).To(Equal("op-in-flight"))

		By("deletion racing with the end of the insert never flips the Slice to ACTIVE")
		racedReq := newAirSlice("air-deleted-after-insert")
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			Return(nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "air-deleted-after-insert-hash").
			DoAndReturn(func(_ context.Context, _, _, name string) (*previewcompute.AcceleratorInterconnect, error) {
				toDelete := &slicev1beta1.Slice{}
				Expect(k8sClient.Get(ctx, racedReq.NamespacedName, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())
				return &previewcompute.AcceleratorInterconnect{
					Name:        name,
					Description: string(toDelete.UID),
					Status:      &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{State: string(util.MMIGHealthStatusActive)},
				}, nil
			}).Times(1)
		mockRelationalCache.EXPECT().AddSlice("air-deleted-after-insert", []string{"p-air-deleted-after-insert"}, "2x2x2").Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, racedReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Requeue).To(BeTrue())
		Expect(k8sClient.Get(ctx, racedReq.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(string(util.MMIGHealthStatusActivating)))
		Expect(meta.FindStatusCondition(fetched.Status.Conditions, util.NodeLabeled)).To(BeNil())
	})

	It("should not create a new AcceleratorInterconnect for an AIR slice while AIR support is disabled", func() {
		reconciler.UseAcceleratorInterconnectResource = false
		name := "air-flag-off-new"
		s := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				Finalizers:  []string{sliceFinalizerName},
				Annotations: map[string]string{util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR, util.RetryAnnotation: util.EnableRetryAnnotation},
			},
			Spec: slicev1beta1.SliceSpec{Type: slicev1beta1.TypeTpu7x, Topology: "2x2x2", PartitionIds: []string{"p-" + name}},
		}
		Expect(k8sClient.Create(ctx, s)).To(Succeed())
		DeferCleanup(func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(s), fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, s)
		})
		_, err := util.PatchSliceCondition(ctx, k8sClient, s, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, util.SliceNotCreated, "", nil)
		Expect(err).NotTo(HaveOccurred())
		migInfo := cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/mig-" + name,
			Nodes: map[string]*cache.NodeInfo{
				"node-1": {Name: "node-1", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-" + name}}},
				"node-2": {Name: "node-2", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-" + name}}},
			},
		}
		mockRelationalCache.EXPECT().GetSliceInfo(name).Return(cache.SliceInfo{}, false).AnyTimes()
		mockRelationalCache.EXPECT().GetMIGByPartitionID("p-"+name).Return(migInfo, true).AnyTimes()
		mockRelationalCache.EXPECT().GetBlockID(gomock.Any()).Return("block-1", true).AnyTimes()
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(s)}
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		cond, found := util.FindSliceCondition(fetched, slicev1beta1.SliceStateConditionType)
		Expect(found).To(BeTrue())
		Expect(cond.Reason).To(Equal(util.SliceCreationFailed))
		Expect(cond.Message).To(ContainSubstring("AIR backend is disabled"))
		Expect(util.HasAIRInterconnectAnnotations(fetched)).To(BeFalse())

		// A retry while AIR stays disabled is rejected again without calling GCE.
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
	})

	It("should allow only one provisioning backend per MIG", func() {
		migInfo := cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/mig-onebackend",
			Nodes: map[string]*cache.NodeInfo{
				"node-1": {Name: "node-1", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-ob-air"}, "2x4x4": {"p-ob-half-a"}, "4x4x4": {"p-ob-cube"}}},
				"node-2": {Name: "node-2", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-ob-air"}, "2x4x4": {"p-ob-half-a"}, "4x4x4": {"p-ob-cube"}}},
				"node-3": {Name: "node-3", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-ob-legacy"}, "2x4x4": {"p-ob-half-b"}, "4x4x4": {"p-ob-cube"}}},
				"node-4": {Name: "node-4", ReservationName: "res-1", ReservationBlockID: "block-1", TopologyPartitionIds: map[string][]string{"2x2x2": {"p-ob-legacy"}, "2x4x4": {"p-ob-half-b"}, "4x4x4": {"p-ob-cube"}}},
			},
		}
		mockRelationalCache.EXPECT().GetMIGByPartitionID(gomock.Any()).Return(migInfo, true).AnyTimes()
		mockRelationalCache.EXPECT().GetBlockID(gomock.Any()).Return("block-1", true).AnyTimes()
		mockRelationalCache.EXPECT().GetSliceInfo(gomock.Any()).Return(cache.SliceInfo{}, false).AnyTimes()
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

		mk := func(name, backend, partition, reason string) *slicev1beta1.Slice {
			s := &slicev1beta1.Slice{
				ObjectMeta: metav1.ObjectMeta{
					Name:        name,
					Namespace:   "default",
					Finalizers:  []string{sliceFinalizerName},
					Annotations: map[string]string{util.ProvisioningBackendAnnotationKey: backend},
				},
				Spec: slicev1beta1.SliceSpec{Type: slicev1beta1.TypeTpu7x, Topology: "2x2x2", PartitionIds: []string{partition}},
			}
			Expect(k8sClient.Create(ctx, s)).To(Succeed())
			DeferCleanup(func() {
				fetched := &slicev1beta1.Slice{}
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(s), fetched); err == nil {
					patch := client.MergeFrom(fetched.DeepCopy())
					controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
					_ = k8sClient.Patch(ctx, fetched, patch)
				}
				_ = k8sClient.Delete(ctx, s)
			})
			_, err := util.PatchSliceCondition(ctx, k8sClient, s, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, reason, "", nil)
			Expect(err).NotTo(HaveOccurred())
			return s
		}

		By("an AIR slice is rejected while a legacy slice on the same MIG is ACTIVE")
		legacy := mk("ob-legacy", util.ProvisioningBackendDS, "p-ob-legacy", util.DynamicSliceActive)
		air := mk("ob-air", util.ProvisioningBackendAIR, "p-ob-air", util.SliceNotCreated)
		passed, err := reconciler.handlePreflightChecks(ctx, air)
		Expect(err).NotTo(HaveOccurred())
		Expect(passed).To(BeFalse())
		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(air), fetched)).To(Succeed())
		cond, _ := util.FindSliceCondition(fetched, slicev1beta1.SliceStateConditionType)
		Expect(cond.Reason).To(Equal(util.SliceCreationFailed))
		Expect(cond.Message).To(ContainSubstring("only one provisioning backend per MIG"))
		Expect(cond.Message).To(ContainSubstring("mig-onebackend"))
		Expect(cond.Message).To(ContainSubstring("ob-legacy"))

		By("a legacy slice is rejected while an AIR slice on the same MIG is ACTIVE")
		_, err = util.PatchSliceCondition(ctx, k8sClient, legacy, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, util.SliceNotCreated, "", nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionTrue, string(util.AIRStateActive), "", nil)
		Expect(err).NotTo(HaveOccurred())
		passed, err = reconciler.handlePreflightChecks(ctx, legacy)
		Expect(err).NotTo(HaveOccurred())
		Expect(passed).To(BeFalse())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(legacy), fetched)).To(Succeed())
		cond, _ = util.FindSliceCondition(fetched, slicev1beta1.SliceStateConditionType)
		Expect(cond.Message).To(ContainSubstring("already hosts " + util.ProvisioningBackendAIR + " slice ob-air"))

		By("a Slice of another backend that holds no GCE resources does not block, and same-backend Slices coexist")
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(air), fetched)).To(Succeed())
		_, err = util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse, util.SliceCreationFailed, "x", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(legacy), fetched)).To(Succeed())
		_, err = util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, util.SliceNotCreated, "", nil)
		Expect(err).NotTo(HaveOccurred())
		passed, err = reconciler.handlePreflightChecks(ctx, fetched)
		Expect(err).NotTo(HaveOccurred())
		Expect(passed).To(BeTrue())
		msg, err := reconciler.otherBackendSliceOnMIGs(ctx, fetched, map[string]string{"p-ob-legacy": "mig-onebackend", "p-ob-air": "mig-onebackend"})
		Expect(err).NotTo(HaveOccurred())
		Expect(msg).To(BeEmpty())
	})

	It("should skip GCE delete when deleting an AIR slice from SliceNotCreated without stamped annotations", func() {
		uncreatedSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-delete-uncreated",
				Namespace: "default",
				Finalizers: []string{
					sliceFinalizerName,
				},
				Annotations: map[string]string{
					util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
				},
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-uncreated"},
			},
		}
		Expect(k8sClient.Create(ctx, uncreatedSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: uncreatedSlice.Name, Namespace: "default"}}

		_, err := util.PatchSliceCondition(ctx, k8sClient, uncreatedSlice, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, util.SliceNotCreated, "", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Delete(ctx, uncreatedSlice)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(uncreatedSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-uncreated"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockRelationalCache.EXPECT().DeleteSlice(uncreatedSlice.Name).Return(nil).Times(1)

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		fetched := &slicev1beta1.Slice{}
		err = k8sClient.Get(ctx, req.NamespacedName, fetched)
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("should drive AIR deletion from GCE state when deleting from SliceNotCreated with stamped annotations, resend DELETE if not DEACTIVATING, and back off when DEACTIVATING", func() {
		stampedSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-delete-stamped-notcreated",
				Namespace: "default",
				Finalizers: []string{
					sliceFinalizerName,
				},
				Annotations: map[string]string{
					util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
					util.AIRInterconnectNameAnnotationKey: "test-air-stamped-ic",
					util.AIRInterconnectZoneAnnotationKey: "us-east1-b",
				},
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-stamped"},
			},
		}
		Expect(k8sClient.Create(ctx, stampedSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: stampedSlice.Name, Namespace: "default"}}

		// Simulate a slice whose reason is still SliceNotCreated after stamping annotations and inserting in GCE
		_, err := util.PatchSliceCondition(ctx, k8sClient, stampedSlice, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, util.SliceNotCreated, "", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Delete(ctx, stampedSlice)).To(Succeed())

		// 1. First reconcile: reason == SliceNotCreated, but GCE has an ACTIVATING interconnect -> sends DELETE and patches DEACTIVATING
		mockRelationalCache.EXPECT().GetSliceInfo(stampedSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-stamped"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-stamped-ic").
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        "test-air-stamped-ic",
				Description: string(stampedSlice.UID),
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusActivating),
				},
			}, nil).Times(1)
		mockGCEHelper.EXPECT().DeleteAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-stamped-ic", gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(1)

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(2 * time.Second))

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(string(util.MMIGHealthStatusDeactivating)))

		// 2. Second reconcile: K8s reason is DEACTIVATING, but GCE state is still ACTIVE -> resends idempotent DELETE
		mockRelationalCache.EXPECT().GetSliceInfo(stampedSlice.Name).Return(cache.SliceInfo{Name: stampedSlice.Name}, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-stamped"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-stamped-ic").
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        "test-air-stamped-ic",
				Description: string(stampedSlice.UID),
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusActive),
				},
			}, nil).Times(1)
		mockGCEHelper.EXPECT().DeleteAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-stamped-ic", gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(2 * time.Second))

		// 3. Third reconcile: GCE state is DEACTIVATING and LastTransitionTime is 40s ago -> backs off capped at 30s without resending DELETE
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		patchCond := client.MergeFrom(fetched.DeepCopy())
		for i := range fetched.Status.Conditions {
			if fetched.Status.Conditions[i].Type == slicev1beta1.SliceStateConditionType {
				fetched.Status.Conditions[i].LastTransitionTime = metav1.NewTime(time.Now().Add(-40 * time.Second))
			}
		}
		Expect(k8sClient.Status().Patch(ctx, fetched, patchCond)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(stampedSlice.Name).Return(cache.SliceInfo{Name: stampedSlice.Name}, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-stamped"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-stamped-ic").
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        "test-air-stamped-ic",
				Description: string(stampedSlice.UID),
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusDeactivating),
				},
			}, nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(30 * time.Second))

		// 4. Fourth reconcile: GCE returns nil (404) -> finalizes immediately
		mockRelationalCache.EXPECT().GetSliceInfo(stampedSlice.Name).Return(cache.SliceInfo{Name: stampedSlice.Name}, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-stamped"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-stamped-ic").
			Return(nil, nil).Times(1)
		mockRelationalCache.EXPECT().DeleteSlice(stampedSlice.Name).Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		err = k8sClient.Get(ctx, req.NamespacedName, fetched)
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("should not delete an AcceleratorInterconnect the Slice doesn't own when deleting the Slice", func() {
		foreignSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "test-air-delete-foreign",
				Namespace:  "default",
				Finalizers: []string{sliceFinalizerName},
				Annotations: map[string]string{
					util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
					util.AIRInterconnectNameAnnotationKey: "other-slice-ic",
					util.AIRInterconnectZoneAnnotationKey: "us-east1-b",
				},
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-foreign"},
			},
		}
		Expect(k8sClient.Create(ctx, foreignSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: foreignSlice.Name, Namespace: "default"}}
		_, err := util.PatchSliceCondition(ctx, k8sClient, foreignSlice, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, util.SliceNotCreated, "", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Delete(ctx, foreignSlice)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(foreignSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-foreign"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "other-slice-ic").
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        "other-slice-ic",
				Description: "uid-of-another-slice",
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusActive),
				},
			}, nil).Times(1)
		mockGCEHelper.EXPECT().DeleteAcceleratorInterconnect(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
		mockRelationalCache.EXPECT().DeleteSlice(foreignSlice.Name).Return(nil).Times(1)

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		err = k8sClient.Get(ctx, req.NamespacedName, &slicev1beta1.Slice{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("should not delete an AcceleratorInterconnect the Slice doesn't own during an N->0 update", func() {
		reconciler.EnableSliceUpdate = true

		foreignSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "test-air-n-to-zero-foreign",
				Namespace:  "default",
				Finalizers: []string{sliceFinalizerName},
				Annotations: map[string]string{
					util.ProvisioningBackendAnnotationKey:       util.ProvisioningBackendAIR,
					util.AIRInterconnectNameAnnotationKey:       "other-slice-ic",
					util.AIRInterconnectZoneAnnotationKey:       "us-east1-b",
					util.SubsliceProvisionedPartitionAnnotation: "p-air-foreign-scale",
				},
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-foreign-scale"},
			},
		}
		Expect(k8sClient.Create(ctx, foreignSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: foreignSlice.Name, Namespace: "default"}}
		defer func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, foreignSlice)
		}()

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		_, err := util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionTrue, string(util.MMIGHealthStatusActive), "", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		patchStatus := client.MergeFrom(fetched.DeepCopy())
		fetched.Status.ObservedGeneration = fetched.Generation
		Expect(k8sClient.Status().Patch(ctx, fetched, patchStatus)).To(Succeed())

		patchSpec := client.MergeFrom(fetched.DeepCopy())
		fetched.Spec.PartitionIds = []string{}
		Expect(k8sClient.Patch(ctx, fetched, patchSpec)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(foreignSlice.Name).Return(cache.SliceInfo{
			Name: foreignSlice.Name, PartitionIDs: []string{"p-air-foreign-scale"}, Topology: "2x2x2",
		}, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-foreign-scale"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "other-slice-ic").
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        "other-slice-ic",
				Description: "uid-of-another-slice",
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusActive),
				},
			}, nil).Times(1)
		mockGCEHelper.EXPECT().DeleteAcceleratorInterconnect(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
		mockRelationalCache.EXPECT().DeleteSlice(foreignSlice.Name).Return(nil).Times(1)

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeZero())

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))
		Expect(fetched.Annotations).NotTo(HaveKey(util.AIRInterconnectNameAnnotationKey))
		Expect(fetched.Annotations).NotTo(HaveKey(util.AIRInterconnectZoneAnnotationKey))
		cond := meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Reason).To(Equal(util.SliceNotCreated))
	})

	It("should return error and retain finalizer on Reconcile if interconnect-zone annotation is missing", func() {
		missingZoneSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-missing-zone",
				Namespace: "default",
				Finalizers: []string{
					sliceFinalizerName,
				},
				Annotations: map[string]string{
					util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
					util.AIRInterconnectNameAnnotationKey: "test-air-missing-zone-hash",
				},
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-missing"},
			},
		}
		Expect(k8sClient.Create(ctx, missingZoneSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: missingZoneSlice.Name, Namespace: "default"}}
		defer func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, missingZoneSlice)
		}()

		_, err := util.PatchSliceCondition(ctx, k8sClient, missingZoneSlice, slicev1beta1.SliceStateConditionType, metav1.ConditionUnknown, string(util.MMIGHealthStatusActivating), "", nil)
		Expect(err).NotTo(HaveOccurred())

		// 1. Reconcile exercises cacheSyncUpAir, which must fail with an error rather than guessing a zone and resetting ACTIVATING to SliceNotCreated
		mockRelationalCache.EXPECT().GetSliceInfo(missingZoneSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(util.AIRInterconnectZoneAnnotationKey))

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		cond := meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(cond.Reason).To(Equal(string(util.MMIGHealthStatusActivating)))

		// 2. When deleting from SliceCreationFailed (so cacheSyncUpAir skips when !hasEntry), Reconcile enters handleAirSliceDeletion,
		// which must return an error without calling GCE and MUST retain the finalizer because interconnect-name is stamped without interconnect-zone.
		_, err = util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse, util.SliceCreationFailed, "failed", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Delete(ctx, fetched)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(missingZoneSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-missing"}, gomock.Any(), false).Return(true, nil).Times(1)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(util.AIRInterconnectZoneAnnotationKey))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(controllerutil.ContainsFinalizer(fetched, sliceFinalizerName)).To(BeTrue())
	})

	It("should form AIR slice after initial 0->N partition assignment when EnableSliceUpdate is true", func() {
		reconciler.EnableSliceUpdate = true

		zeroPartSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-zero-to-n",
				Namespace: "default",
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{},
			},
		}
		Expect(k8sClient.Create(ctx, zeroPartSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: zeroPartSlice.Name, Namespace: "default"}}
		defer func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, zeroPartSlice)
		}()

		migInfo := cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/test-mig",
			Nodes: map[string]*cache.NodeInfo{
				"node-1": {
					Name:               "node-1",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-zero"},
					},
				},
				"node-2": {
					Name:               "node-2",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-zero"},
					},
				},
			},
		}
		expectedInterconnectName := util.GetResourceName(zeroPartSlice.Name, reconciler.ClusterHash)
		mockRelationalCache.EXPECT().GetBlockID(gomock.Any()).Return("block-1", true).AnyTimes()

		// Pass 1 & 2: Reconcile initializes finalizer + provisioning-backend annotation and SliceState=SliceNotCreated
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Annotations[util.ProvisioningBackendAnnotationKey]).To(Equal(util.ProvisioningBackendAIR))
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))

		// Update PartitionIds from 0 -> 1 (which increments Generation > ObservedGeneration)
		patchSpec := client.MergeFrom(fetched.DeepCopy())
		fetched.Spec.PartitionIds = []string{"p-air-zero"}
		Expect(k8sClient.Patch(ctx, fetched, patchSpec)).To(Succeed())
		Expect(fetched.Generation).To(BeNumerically(">", fetched.Status.ObservedGeneration))

		// Pass 3: Reconcile bypasses legacy MMIG handleSliceUpdate, runs preflight checks + handleAirSliceFormation, and syncs ObservedGeneration
		mockRelationalCache.EXPECT().GetSliceInfo(zeroPartSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockRelationalCache.EXPECT().GetMIGByPartitionID("p-air-zero").Return(migInfo, true).Times(2)
		mockRelationalCache.EXPECT().AddSlice(zeroPartSlice.Name, []string{"p-air-zero"}, "2x2x2").Return(nil).Times(1)
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).
			DoAndReturn(func(ctx context.Context, projectID, zone string, s *slicev1beta1.Slice, clusterHash string) error {
				Expect(s.Status.ObservedGeneration).To(Equal(s.Generation))
				return nil
			}).Times(1)
		expectActivatingAirAfterInsert(mockGCEHelper, req.NamespacedName)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))
		Expect(fetched.Annotations[util.AIRInterconnectNameAnnotationKey]).To(Equal(expectedInterconnectName))
		Expect(fetched.Annotations[util.AIRInterconnectZoneAnnotationKey]).To(Equal("us-east1-b"))
		Expect(fetched.Annotations[util.SubsliceProvisionedPartitionAnnotation]).To(Equal("p-air-zero"))
		cond := meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Reason).To(Equal(string(util.MMIGHealthStatusActivating)))
	})

	It("should advance ObservedGeneration on preflight failure during AIR 0->N update", func() {
		reconciler.EnableSliceUpdate = true

		zeroPartSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-zero-to-n-preflight-fail",
				Namespace: "default",
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{},
			},
		}
		Expect(k8sClient.Create(ctx, zeroPartSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: zeroPartSlice.Name, Namespace: "default"}}
		defer func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, zeroPartSlice)
		}()

		// Pass 1 & 2: Initialize finalizer and SliceNotCreated
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())

		// Update 0 -> N with a partition that fails preflight (no MIG info in cache)
		patchSpec := client.MergeFrom(fetched.DeepCopy())
		fetched.Spec.PartitionIds = []string{"p-missing-mig"}
		Expect(k8sClient.Patch(ctx, fetched, patchSpec)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(zeroPartSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockRelationalCache.EXPECT().GetMIGByPartitionID("p-missing-mig").Return(cache.MIGInfo{}, false).Times(1)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))
		cond := meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Reason).To(Equal(util.SliceCreationFailed))
		Expect(cond.Message).To(ContainSubstring(util.PreflightCheckError))
	})

	It("should scale down AIR slice from N->0 (Pattern 2) and reactivate 0->N (Pattern 1)", func() {
		reconciler.EnableSliceUpdate = true

		airUpdateSlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-air-n-to-zero",
				Namespace: "default",
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-scale"},
			},
		}
		Expect(k8sClient.Create(ctx, airUpdateSlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: airUpdateSlice.Name, Namespace: "default"}}
		defer func() {
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, airUpdateSlice)
		}()

		migInfo := cache.MIGInfo{
			Name: "https://www.googleapis.com/compute/v1/projects/test-project/zones/us-east1-b/instanceGroupManagers/test-mig",
			Nodes: map[string]*cache.NodeInfo{
				"node-1": {
					Name:               "node-1",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-scale"},
					},
				},
				"node-2": {
					Name:               "node-2",
					ReservationName:    "res-1",
					ReservationBlockID: "block-1",
					TopologyPartitionIds: map[string][]string{
						"2x2x2": {"p-air-scale"},
					},
				},
			},
		}
		expectedInterconnectName := util.GetResourceName(airUpdateSlice.Name, reconciler.ClusterHash)
		mockRelationalCache.EXPECT().GetBlockID(gomock.Any()).Return("block-1", true).AnyTimes()

		// Pass 1 & 2: Add finalizer, provisioning-backend annotation, and SliceNotCreated
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// Pass 3: Preflight + CreateAcceleratorInterconnect -> ACTIVATING
		mockRelationalCache.EXPECT().GetSliceInfo(airUpdateSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockRelationalCache.EXPECT().GetMIGByPartitionID("p-air-scale").Return(migInfo, true).Times(2)
		mockRelationalCache.EXPECT().AddSlice(airUpdateSlice.Name, []string{"p-air-scale"}, "2x2x2").Return(nil).Times(1)
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).Return(nil).Times(1)
		expectActivatingAirAfterInsert(mockGCEHelper, req.NamespacedName)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// Pass 4: Promote to ACTIVE -> label nodes and mark Ready=True
		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Annotations[util.SubsliceProvisionedPartitionAnnotation]).To(Equal("p-air-scale"))
		_, err = util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionTrue, string(util.MMIGHealthStatusActive), "", nil)
		Expect(err).NotTo(HaveOccurred())

		activeSliceInfo := cache.SliceInfo{
			Name:         airUpdateSlice.Name,
			PartitionIDs: []string{"p-air-scale"},
			Topology:     "2x2x2",
		}
		mockRelationalCache.EXPECT().GetSliceInfo(airUpdateSlice.Name).Return(activeSliceInfo, true).Times(1)
		mockRelationalCache.EXPECT().AddSlice(airUpdateSlice.Name, []string{"p-air-scale"}, "2x2x2").Return(nil).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-scale"}, gomock.Any(), true).Return(false, nil).Times(1)
		mockKubeHelper.EXPECT().LabelNodeGroup(gomock.Any(), gomock.Any(), "p-air-scale").Return(nil).Times(1)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Annotations[util.SubsliceProvisionedPartitionAnnotation]).To(Equal("p-air-scale"))
		cond := meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		nodeCond := meta.FindStatusCondition(fetched.Status.Conditions, util.NodeLabeled)
		Expect(nodeCond).NotTo(BeNil())
		Expect(nodeCond.Status).To(Equal(metav1.ConditionTrue))

		// Pattern 2: Update PartitionIds from N -> 0
		patchSpec := client.MergeFrom(fetched.DeepCopy())
		fetched.Spec.PartitionIds = []string{}
		Expect(k8sClient.Patch(ctx, fetched, patchSpec)).To(Succeed())
		Expect(fetched.Generation).To(BeNumerically(">", fetched.Status.ObservedGeneration))

		// Pass 5: First N->0 reconcile unlabels nodes via provisioned-partition, dispatches DeleteAcceleratorInterconnect, and requeues after 2s waiting for 404
		mockRelationalCache.EXPECT().GetSliceInfo(airUpdateSlice.Name).Return(activeSliceInfo, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-scale"}, gomock.Any(), false).Return(false, nil).Times(1)
		mockKubeHelper.EXPECT().UnlabelNodeGroup(gomock.Any(), gomock.Any(), "p-air-scale").Return(nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName).
			Return(&previewcompute.AcceleratorInterconnect{
				Name:        expectedInterconnectName,
				Description: string(airUpdateSlice.UID),
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusActive),
				},
			}, nil).Times(1)
		mockGCEHelper.EXPECT().DeleteAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName, gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(1)

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(airDeleteInitialPollInterval))

		// Pass 6: Second N->0 reconcile observes 404 (nil interconnect), evicts RelationalCache, clears provisioned-partition, sets SliceNotCreated & NodeLabelIsRemoved, advances ObservedGeneration, and retains finalizer
		mockRelationalCache.EXPECT().GetSliceInfo(airUpdateSlice.Name).Return(activeSliceInfo, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-scale"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", expectedInterconnectName).
			Return(nil, nil).Times(1)
		mockRelationalCache.EXPECT().DeleteSlice(airUpdateSlice.Name).Return(nil).Times(1)

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeZero())

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(controllerutil.ContainsFinalizer(fetched, sliceFinalizerName)).To(BeTrue())
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))
		Expect(fetched.Annotations).NotTo(HaveKey(util.SubsliceProvisionedPartitionAnnotation))
		// The interconnect identity is cleared so that a later 0->N can stamp one for partitions in another zone.
		Expect(fetched.Annotations).NotTo(HaveKey(util.AIRInterconnectNameAnnotationKey))
		Expect(fetched.Annotations).NotTo(HaveKey(util.AIRInterconnectZoneAnnotationKey))

		readyCond := meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(readyCond).NotTo(BeNil())
		Expect(readyCond.Status).To(Equal(metav1.ConditionUnknown))
		Expect(readyCond.Reason).To(Equal(util.SliceNotCreated))
		Expect(readyCond.Message).To(Equal("Slice update completed successfully"))

		nodeCond = meta.FindStatusCondition(fetched.Status.Conditions, util.NodeLabeled)
		Expect(nodeCond).NotTo(BeNil())
		Expect(nodeCond.Status).To(Equal(metav1.ConditionFalse))
		Expect(nodeCond.Reason).To(Equal(util.NodeLabelIsRemoved))
		Expect(nodeCond.Message).To(Equal(util.NodeLabelingCompleted))

		// Pattern 1 Reactivation: Update PartitionIds from 0 -> N again
		patchReactivate := client.MergeFrom(fetched.DeepCopy())
		fetched.Spec.PartitionIds = []string{"p-air-scale"}
		Expect(k8sClient.Patch(ctx, fetched, patchReactivate)).To(Succeed())

		mockRelationalCache.EXPECT().GetSliceInfo(airUpdateSlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		// Reactivation stamps the interconnect identity again (the N->0 update cleared it), which resolves the MIG once more.
		mockRelationalCache.EXPECT().GetMIGByPartitionID("p-air-scale").Return(migInfo, true).Times(2)
		mockRelationalCache.EXPECT().AddSlice(airUpdateSlice.Name, []string{"p-air-scale"}, "2x2x2").Return(nil).Times(1)
		mockGCEHelper.EXPECT().CreateAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any(), reconciler.ClusterHash).Return(nil).Times(1)
		expectActivatingAirAfterInsert(mockGCEHelper, req.NamespacedName)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))
		Expect(fetched.Annotations[util.SubsliceProvisionedPartitionAnnotation]).To(Equal("p-air-scale"))
		Expect(fetched.Annotations[util.AIRInterconnectNameAnnotationKey]).To(Equal(expectedInterconnectName))
		Expect(fetched.Annotations[util.AIRInterconnectZoneAnnotationKey]).To(Equal("us-east1-b"))
		readyCond = meta.FindStatusCondition(fetched.Status.Conditions, slicev1beta1.SliceStateConditionType)
		Expect(readyCond).NotTo(BeNil())
		Expect(readyCond.Reason).To(Equal(string(util.MMIGHealthStatusActivating)))
	})

	It("should recover cleanly if N->0 annotation clearing or final observedGeneration status patch fails", func() {
		reconciler.EnableSliceUpdate = true

		retrySlice := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "test-air-n-to-zero-patch-retry",
				Namespace:  "default",
				Finalizers: []string{sliceFinalizerName},
				Annotations: map[string]string{
					util.ProvisioningBackendAnnotationKey:       util.ProvisioningBackendAIR,
					util.AIRInterconnectNameAnnotationKey:       "test-air-retry-ic",
					util.AIRInterconnectZoneAnnotationKey:       "us-east1-b",
					util.SubsliceProvisionedPartitionAnnotation: "p-air-retry",
				},
			},
			Spec: slicev1beta1.SliceSpec{
				Type:         slicev1beta1.TypeTpu7x,
				Topology:     "2x2x2",
				PartitionIds: []string{"p-air-retry"},
			},
		}
		Expect(k8sClient.Create(ctx, retrySlice)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: retrySlice.Name, Namespace: "default"}}
		defer func() {
			reconciler.Client = k8sClient
			fetched := &slicev1beta1.Slice{}
			if err := k8sClient.Get(ctx, req.NamespacedName, fetched); err == nil {
				patch := client.MergeFrom(fetched.DeepCopy())
				controllerutil.RemoveFinalizer(fetched, sliceFinalizerName)
				_ = k8sClient.Patch(ctx, fetched, patch)
			}
			_ = k8sClient.Delete(ctx, retrySlice)
		}()

		// Put the Slice in DEACTIVATING with ObservedGeneration == Generation, then scale down N -> 0.
		fetched := &slicev1beta1.Slice{}
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		_, err := util.PatchSliceCondition(ctx, k8sClient, fetched, slicev1beta1.SliceStateConditionType, metav1.ConditionFalse, string(util.AIRStateDeactivating), "Deactivating", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		patchObs := client.MergeFrom(fetched.DeepCopy())
		fetched.Status.ObservedGeneration = fetched.Generation
		Expect(k8sClient.Status().Patch(ctx, fetched, patchObs)).To(Succeed())

		patchSpec := client.MergeFrom(fetched.DeepCopy())
		fetched.Spec.PartitionIds = []string{}
		Expect(k8sClient.Patch(ctx, fetched, patchSpec)).To(Succeed())
		Expect(fetched.Generation).To(BeNumerically(">", fetched.Status.ObservedGeneration))

		interceptClient := &airPatchInterceptClient{Client: k8sClient}
		reconciler.Client = interceptClient

		// Reconcile 1: conditions patch to SliceNotCreated succeeds, but clearing annotations fails.
		interceptClient.failNextPatch = errors.New("injected metadata patch failure")
		mockRelationalCache.EXPECT().GetSliceInfo(retrySlice.Name).Return(cache.SliceInfo{
			Name: retrySlice.Name, PartitionIDs: []string{"p-air-retry"}, Topology: "2x2x2",
		}, true).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-retry"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-retry-ic").
			Return(nil, nil).Times(1)
		mockRelationalCache.EXPECT().DeleteSlice(retrySlice.Name).Return(nil).Times(1)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("injected metadata patch failure")))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(util.SliceNotCreated))
		Expect(fetched.Annotations[util.AIRInterconnectNameAnnotationKey]).To(Equal("test-air-retry-ic"))
		Expect(fetched.Annotations[util.AIRInterconnectZoneAnnotationKey]).To(Equal("us-east1-b"))
		Expect(fetched.Status.ObservedGeneration).To(BeNumerically("<", fetched.Generation))

		// Reconcile 2: identity is still set -> re-entry GETs 404, clears annotations, then final ObservedGeneration status patch fails.
		interceptClient.failNextStatusPatch = errors.New("injected observedGeneration status patch failure")
		mockRelationalCache.EXPECT().GetSliceInfo(retrySlice.Name).Return(cache.SliceInfo{}, false).Times(1)
		mockKubeHelper.EXPECT().CheckNodeLabels(gomock.Any(), []string{"p-air-retry"}, gomock.Any(), false).Return(true, nil).Times(1)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", "test-air-retry-ic").
			Return(nil, nil).Times(1)
		mockRelationalCache.EXPECT().DeleteSlice(retrySlice.Name).Return(nil).Times(1)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("injected observedGeneration status patch failure")))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(util.FindStateCondition(fetched)).To(Equal(util.SliceNotCreated))
		Expect(fetched.Annotations).NotTo(HaveKey(util.AIRInterconnectNameAnnotationKey))
		Expect(fetched.Annotations).NotTo(HaveKey(util.AIRInterconnectZoneAnnotationKey))
		Expect(fetched.Annotations).NotTo(HaveKey(util.SubsliceProvisionedPartitionAnnotation))
		Expect(fetched.Status.ObservedGeneration).To(BeNumerically("<", fetched.Generation))

		// Reconcile 3: identity is already cleared and condition is SliceNotCreated -> neverCreatedInGCE is true
		// (no GCE GET needed) and ObservedGeneration advances cleanly.
		// GetSliceInfo is called once by cacheSyncUpAir and once by getEffectiveAirPartitions (since
		// both provisioned-partition and spec.partitionIds are now empty).
		mockRelationalCache.EXPECT().GetSliceInfo(retrySlice.Name).Return(cache.SliceInfo{}, false).Times(2)
		mockGCEHelper.EXPECT().GetAcceleratorInterconnect(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
		mockRelationalCache.EXPECT().DeleteSlice(retrySlice.Name).Return(nil).Times(1)

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, fetched)).To(Succeed())
		Expect(fetched.Status.ObservedGeneration).To(Equal(fetched.Generation))
		Expect(util.FindStateCondition(fetched)).To(Equal(util.SliceNotCreated))
		Expect(controllerutil.ContainsFinalizer(fetched, sliceFinalizerName)).To(BeTrue())
	})
})

type airPatchInterceptClient struct {
	client.Client
	failNextPatch       error
	failNextStatusPatch error
}

func (c *airPatchInterceptClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if c.failNextPatch != nil {
		err := c.failNextPatch
		c.failNextPatch = nil
		return err
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *airPatchInterceptClient) Status() client.StatusWriter {
	return &airStatusPatchInterceptWriter{
		StatusWriter: c.Client.Status(),
		parent:       c,
	}
}

type airStatusPatchInterceptWriter struct {
	client.StatusWriter
	parent *airPatchInterceptClient
}

func (w *airStatusPatchInterceptWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if w.parent.failNextStatusPatch != nil {
		err := w.parent.failNextStatusPatch
		w.parent.failNextStatusPatch = nil
		return err
	}
	return w.StatusWriter.Patch(ctx, obj, patch, opts...)
}

// expectActivatingAirAfterInsert mocks the real-time AcceleratorInterconnect GET issued by
// handleAirSliceFormation right after a successful insert, returning an ACTIVATING interconnect
// owned by the Slice.
func expectActivatingAirAfterInsert(m *mocks.MockGCEClient, key types.NamespacedName) {
	m.EXPECT().GetAcceleratorInterconnect(gomock.Any(), "test-project", "us-east1-b", gomock.Any()).
		DoAndReturn(func(ctx context.Context, _, _ string, name string) (*previewcompute.AcceleratorInterconnect, error) {
			s := &slicev1beta1.Slice{}
			Expect(k8sClient.Get(ctx, key, s)).To(Succeed())
			return &previewcompute.AcceleratorInterconnect{
				Name:        name,
				Description: string(s.UID),
				Status: &previewcompute.AcceleratorInterconnectAcceleratorInterconnectStatus{
					State: string(util.MMIGHealthStatusActivating),
				},
			}, nil
		}).Times(1)
}
