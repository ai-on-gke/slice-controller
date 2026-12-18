/*
Copyright 2025 Google LLC.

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

package v1beta1_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	slicev1beta1 "slice-controller/api/v1beta1"
	"slice-controller/internal/util"
	"slice-controller/internal/webhook/v1beta1"

	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

var _ = Describe("Slice Webhook", func() {
	const topology4x8x8 = "4x8x8"
	const topology4x4x4 = "4x4x4"
	const topology2x2x1 = "2x2x1"
	var (
		obj    *slicev1beta1.Slice
		oldObj *slicev1beta1.Slice
		v      *v1beta1.SliceCustomValidator
	)

	BeforeEach(func() {
		obj = &slicev1beta1.Slice{ObjectMeta: metav1.ObjectMeta{Name: "test-slice"}}
		oldObj = &slicev1beta1.Slice{ObjectMeta: metav1.ObjectMeta{Name: "test-slice"}}
		v = &v1beta1.SliceCustomValidator{EnableSliceUpdate: true, ControllerUsername: testControllerUsername}
		Expect(v).NotTo(BeNil(), "Expected validator to be initialized")
		Expect(oldObj).NotTo(BeNil(), "Expected oldObj to be initialized")
		Expect(obj).NotTo(BeNil(), "Expected obj to be initialized")
	})

	AfterEach(func() {
		// TODO (user): Add any teardown logic common to all tests
	})

	Context("When creating Slice under Defaulting Webhook", func() {
		// TODO (user): Add logic for defaulting webhooks
		// Example:
		// It("Should apply defaults when a required field is empty", func() {
		//     By("simulating a scenario where defaults should be applied")
		//     obj.SomeFieldWithDefault = ""
		//     By("calling the Default method to apply defaults")
		//     defaulter.Default(ctx, obj)
		//     By("checking that the default values are set")
		//     Expect(obj.SomeFieldWithDefault).To(Equal("default_value"))
		// })
	})

	Context("When updating Slice under Validating Webhook", func() {
		BeforeEach(func() {
			obj.Spec.Type = slicev1beta1.TypeTpu7x
			obj.Spec.Topology = topology4x4x4
			obj.Spec.PartitionIds = []string{"p1"}

			oldObj.Spec.Type = slicev1beta1.TypeTpu7x
			oldObj.Spec.Topology = topology4x4x4
			oldObj.Spec.PartitionIds = []string{"p1"}
		})

		It("Should admit valid update", func() {
			_, err := v.ValidateUpdate(context.Background(), oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("Should deny update if partition count does not match topology", func() {
			oldObj.Spec.PartitionIds = []string{}        // Start from 0 to allow update
			obj.Spec.PartitionIds = []string{"p1", "p2"} // Mismatch for 4x4x4
			_, err := v.ValidateUpdate(context.Background(), oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("the topology " + topology4x4x4 + " indicates 1 partitions, but found 2 partitions"))
		})

		It("Should deny update if topology is changed", func() {
			obj.Spec.Topology = topology4x8x8
			_, err := v.ValidateUpdate(context.Background(), oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("topology is immutable, cannot change from " + topology4x4x4 + " to " + topology4x8x8))
		})

		It("Should admit update to empty partitions", func() {
			obj.Spec.PartitionIds = []string{} // Allowed
			_, err := v.ValidateUpdate(context.Background(), oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("Should deny update to partitions when slice update is disabled", func() {
			v.EnableSliceUpdate = false
			obj.Spec.PartitionIds = []string{"p2"} // Changed from p1
			_, err := v.ValidateUpdate(context.Background(), oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("slice update is disabled; cannot update partitionIds"))
		})

		It("Should admit update to metadata (finalizers) when slice update is disabled", func() {
			v.EnableSliceUpdate = false
			obj.ObjectMeta.Finalizers = []string{"another-finalizer"}
			_, err := v.ValidateUpdate(context.Background(), oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

	})

	Context("when validating Slice accelerator spec", func() {
		It("should return an error for an unsupported accelerator type", func() {
			obj.Spec = slicev1beta1.SliceSpec{
				Type: "unsupported-type",
			}
			_, err := v.ValidateCreate(context.Background(), obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unsupported-type is not supported"))
		})

		Context("for tpu7x accelerator type", func() {
			BeforeEach(func() {
				obj.Spec.Type = "tpu7x"
			})

			It("should succeed for a valid topology", func() {
				obj.Spec.Topology = topology4x8x8 // 4*8*8/64 = 4 partitions
				obj.Spec.PartitionIds = []string{"p1", "p2", "p3", "p4"}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).NotTo(HaveOccurred())
			})

			It("should succeed for an empty partition list with valid topology", func() {
				obj.Spec.Topology = topology4x8x8
				obj.Spec.PartitionIds = []string{}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).NotTo(HaveOccurred())
			})

			It("should succeed for an empty partition list with small topology", func() {
				obj.Spec.Topology = "2x2x4"
				obj.Spec.PartitionIds = []string{}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).NotTo(HaveOccurred())
			})

			It("should succeed for special small topologies", func() {
				obj.Spec.PartitionIds = []string{"p1"}
				topologies := []string{topology2x2x1, "2x2x2", "2x2x4", "2x4x4"}
				for _, topology := range topologies {
					By("checking topology " + topology)
					obj.Spec.Topology = topology
					_, err := v.ValidateCreate(context.Background(), obj)
					Expect(err).NotTo(HaveOccurred())
				}
			})

			It("should succeed for empty partitionIds on special small topologies", func() {
				obj.Spec.PartitionIds = []string{}
				topologies := []string{topology2x2x1, "2x2x2", "2x2x4", "2x4x4"}
				for _, topology := range topologies {
					By("checking topology " + topology)
					obj.Spec.Topology = topology
					_, err := v.ValidateCreate(context.Background(), obj)
					Expect(err).NotTo(HaveOccurred())
				}
			})

			It("should fail for special small topologies with incorrect partition count", func() {
				obj.Spec.Topology = topology2x2x1
				obj.Spec.PartitionIds = []string{"p1", "p2"}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("there should be exactly 1 partition, but found: 2"))
			})

			It("should fail if partition IDs contain empty string", func() {
				obj.Spec.Topology = topology4x8x8
				obj.Spec.PartitionIds = []string{"p1", "", "p3", "p4"}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("partition ID cannot be empty"))
			})

			It("should fail for a valid topology with incorrect partition count", func() {
				obj.Spec.Topology = topology4x8x8 // Expects 4 partitions
				obj.Spec.PartitionIds = []string{"p1", "p2"}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("the topology 4x8x8 indicates 4 partitions, but found 2 partitions in the spec"))
			})

			It("should fail for superslicing topology with incorrect partition count", func() {
				obj.Spec.Topology = topology4x8x8 // Expects 4 partitions
				obj.Spec.PartitionIds = []string{"p1"}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("the topology 4x8x8 indicates 4 partitions, but found 1 partitions in the spec"))
			})

			It("should fail for a 2-dimensional topology", func() {
				obj.Spec.Topology = "4x4"
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("tpu7x topology format must be AxBxC"))
			})

			It("should fail if dimensions are not multiples of 4", func() {
				obj.Spec.Topology = "4x4x6"
				obj.Spec.PartitionIds = []string{"p1", "p2"} // 4*4*6/64 is not integer
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("dimensions must be multiples of 4"))
			})

			It("should fail if dimensions are not sorted (X <= Y <= Z)", func() {
				By("checking Y > Z")
				obj.Spec.Topology = "4x8x4"
				obj.Spec.PartitionIds = []string{"p1", "p2"}
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("dimensions must satisfy X <= Y <= Z"))

				By("checking X > Y")
				obj.Spec.Topology = "8x4x8"
				obj.Spec.PartitionIds = []string{"p1", "p2", "p3", "p4"}
				_, err = v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("dimensions must satisfy X <= Y <= Z"))
			})

			It("should fail if the product of dimensions exceeds the maximum", func() {
				obj.Spec.Topology = "20x20x24"              // 9600 > 9216
				obj.Spec.PartitionIds = make([]string, 150) // 20*20*24/64 = 150
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("exceeds maximum of 9216"))
			})
		})

	})

	Context("when validating Slice name", func() {
		BeforeEach(func() {
			// Common spec for name validation tests
			obj.Spec = slicev1beta1.SliceSpec{
				Type:     "tpu7x",
				Topology: "2x2x1",
			}
		})

		It("should succeed if the name is 49 characters or less", func() {
			By("having a name with 49 characters")
			obj.ObjectMeta.Name = "verylong-slice-name-that-is-exactly-49-characters"
			Expect(obj.ObjectMeta.Name).To(HaveLen(49))
			_, err := v.ValidateCreate(context.Background(), obj)
			Expect(err).NotTo(HaveOccurred())

			By("having a name with less than 49 characters")
			obj.ObjectMeta.Name = "short-name"
			_, err = v.ValidateCreate(context.Background(), obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should fail if the name is longer than 49 characters", func() {
			obj.ObjectMeta.Name = "a-super-duper-extremely-long-slice-name-that-is-over-49-chars"
			_, err := v.ValidateCreate(context.Background(), obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("must be no more than 49 characters"))
		})

		It("should succeed for valid names matching the regex", func() {
			validNames := []string{"a", "slice-1", "another-slice-name-with-digits-123"}
			for _, name := range validNames {
				By("testing a valid name: " + name)
				obj.ObjectMeta.Name = name
				_, err := v.ValidateCreate(context.Background(), obj)
				Expect(err).NotTo(HaveOccurred())
			}
		})

		It("should fail for invalid names not matching the regex", func() {
			invalidNames := map[string]string{
				"must start with a lowercase letter": "1-slice",
				"must not start with a dash":         "-slice",
				"must not contain uppercase letters": "Slice",
				"must not end with a dash":           "slice-",
				"must not contain special chars":     "slice_1",
			}

			for reason, name := range invalidNames {
				By("testing an invalid name that "+reason+": "+name, func() {
					obj.ObjectMeta.Name = name
					_, err := v.ValidateCreate(context.Background(), obj)
					Expect(err).To(HaveOccurred())
					Expect(err.Error()).To(ContainSubstring(`must match the regex [a-z]([-a-z0-9]*[a-z0-9])?`))
				})
			}
		})

		It("should fail if the name starts with an uppercase letter", func() {
			obj.ObjectMeta.Name = "My-slice"
			_, err := v.ValidateCreate(context.Background(), obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(`must match the regex [a-z]([-a-z0-9]*[a-z0-9])?`))
		})
	})

	Context("when validating AIR backend on Update", func() {
		It("should enforce immutability of air provisioning-backend annotation and reject partition updates", func() {
			v.EnableSliceUpdate = true
			v.SupportSubsliceUpdate = true

			oldSlice := &slicev1beta1.Slice{
				ObjectMeta: metav1.ObjectMeta{
					Name: "air-slice",
					Annotations: map[string]string{
						util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
					},
				},
				Spec: slicev1beta1.SliceSpec{
					Type:         slicev1beta1.TypeTpu7x,
					Topology:     "2x2x2",
					PartitionIds: []string{"p1"},
				},
			}

			// 1. Attempting to change provisioning-backend from air to dynamic-slicing should fail
			mutatedBackendSlice := oldSlice.DeepCopy()
			mutatedBackendSlice.Annotations[util.ProvisioningBackendAnnotationKey] = util.ProvisioningBackendDS
			_, err := v.ValidateUpdate(controllerContext(), oldSlice, mutatedBackendSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("immutable"))

			// 2. Attempting to change partitionIds on an AIR slice should fail
			mutatedPartitionsSlice := oldSlice.DeepCopy()
			mutatedPartitionsSlice.Spec.PartitionIds = []string{"p2"}
			_, err = v.ValidateUpdate(context.Background(), oldSlice, mutatedPartitionsSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("slice partition update is not supported"))

			const (
				testInterconnectName = "air-slice-hash"
				testInterconnectZone = "us-east1-b"
			)

			// 3. Initial stamping of interconnect-name and interconnect-zone should succeed
			stampedSlice := oldSlice.DeepCopy()
			stampedSlice.Annotations[util.AIRInterconnectNameAnnotationKey] = testInterconnectName
			stampedSlice.Annotations[util.AIRInterconnectZoneAnnotationKey] = testInterconnectZone
			_, err = v.ValidateUpdate(controllerContext(), oldSlice, stampedSlice)
			Expect(err).NotTo(HaveOccurred())

			// 4. Mutating or removing interconnect-name or interconnect-zone once stamped should fail
			mutatedZoneSlice := stampedSlice.DeepCopy()
			mutatedZoneSlice.Annotations[util.AIRInterconnectZoneAnnotationKey] = "us-east1-c"
			_, err = v.ValidateUpdate(controllerContext(), stampedSlice, mutatedZoneSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(util.AIRInterconnectZoneAnnotationKey + " annotation is immutable"))

			deletedNameSlice := stampedSlice.DeepCopy()
			delete(deletedNameSlice.Annotations, util.AIRInterconnectNameAnnotationKey)
			_, err = v.ValidateUpdate(controllerContext(), stampedSlice, deletedNameSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(util.AIRInterconnectNameAnnotationKey + " annotation is immutable"))

			mutatedNameSlice := stampedSlice.DeepCopy()
			mutatedNameSlice.Annotations[util.AIRInterconnectNameAnnotationKey] = "different-name"
			_, err = v.ValidateUpdate(controllerContext(), stampedSlice, mutatedNameSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(util.AIRInterconnectNameAnnotationKey + " annotation is immutable"))

			nilAnnotationsSlice := stampedSlice.DeepCopy()
			nilAnnotationsSlice.Annotations = nil
			_, err = v.ValidateUpdate(controllerContext(), stampedSlice, nilAnnotationsSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("annotation is immutable"))

			// 5. Stamping AIR backend while simultaneously changing partitionIds should fail
			unannotatedSlice := oldSlice.DeepCopy()
			unannotatedSlice.Annotations = nil
			stampedAndMutatedSlice := oldSlice.DeepCopy()
			stampedAndMutatedSlice.Spec.PartitionIds = []string{"p2"}
			_, err = v.ValidateUpdate(controllerContext(), unannotatedSlice, stampedAndMutatedSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("slice partition update is not supported"))

			// 6. Adding provisioning-backend annotation once slice already has a state condition should fail
			existingDSSlice := unannotatedSlice.DeepCopy()
			existingDSSlice.Status.Conditions = []metav1.Condition{
				{
					Type:   slicev1beta1.SliceStateConditionType,
					Status: metav1.ConditionUnknown,
					Reason: util.SliceNotCreated,
				},
			}
			dsToAirSlice := existingDSSlice.DeepCopy()
			dsToAirSlice.Annotations = map[string]string{
				util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR,
			}
			_, err = v.ValidateUpdate(controllerContext(), existingDSSlice, dsToAirSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(util.ProvisioningBackendAnnotationKey + " annotation is immutable"))

			// 7. Adding interconnect identity annotations to a non-AIR slice, an ACTIVE slice, or a deleting slice should fail
			dsWithIdentity := existingDSSlice.DeepCopy()
			dsWithIdentity.Annotations = map[string]string{
				util.AIRInterconnectNameAnnotationKey: testInterconnectName,
				util.AIRInterconnectZoneAnnotationKey: testInterconnectZone,
			}
			_, err = v.ValidateUpdate(controllerContext(), existingDSSlice, dsWithIdentity)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("annotation is immutable"))

			activeAirSlice := oldSlice.DeepCopy()
			activeAirSlice.Status.Conditions = []metav1.Condition{
				{
					Type:   slicev1beta1.SliceStateConditionType,
					Status: metav1.ConditionTrue,
					Reason: string(util.MMIGHealthStatusActive),
				},
			}
			activeAirWithIdentity := activeAirSlice.DeepCopy()
			activeAirWithIdentity.Annotations[util.AIRInterconnectNameAnnotationKey] = testInterconnectName
			activeAirWithIdentity.Annotations[util.AIRInterconnectZoneAnnotationKey] = testInterconnectZone
			_, err = v.ValidateUpdate(controllerContext(), activeAirSlice, activeAirWithIdentity)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("annotation is immutable"))

			now := metav1.Now()
			deletingAirSlice := oldSlice.DeepCopy()
			deletingAirSlice.ObjectMeta.DeletionTimestamp = &now
			deletingAirWithIdentity := deletingAirSlice.DeepCopy()
			deletingAirWithIdentity.Annotations[util.AIRInterconnectNameAnnotationKey] = testInterconnectName
			deletingAirWithIdentity.Annotations[util.AIRInterconnectZoneAnnotationKey] = testInterconnectZone
			_, err = v.ValidateUpdate(controllerContext(), deletingAirSlice, deletingAirWithIdentity)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("annotation is immutable"))

			// 8. Creating a Slice with interconnect identity annotations already set should fail
			_, err = v.ValidateCreate(context.Background(), stampedSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("AIR interconnect identity annotations cannot be set on creation"))

			// 9. An AIR slice supports 0->N and N->0 partition updates, but rejects N->M updates
			emptyAirSlice := oldSlice.DeepCopy()
			emptyAirSlice.Spec.PartitionIds = nil
			emptyAirSlice.Status.Conditions = []metav1.Condition{
				{
					Type:   slicev1beta1.SliceStateConditionType,
					Status: metav1.ConditionUnknown,
					Reason: util.SliceNotCreated,
				},
			}
			assignedAirSlice := emptyAirSlice.DeepCopy()
			assignedAirSlice.Spec.PartitionIds = []string{"p1"}
			_, err = v.ValidateUpdate(context.Background(), emptyAirSlice, assignedAirSlice)
			Expect(err).NotTo(HaveOccurred())

			// N->M update is rejected
			reassignedAirSlice := assignedAirSlice.DeepCopy()
			reassignedAirSlice.Spec.PartitionIds = []string{"p2"}
			_, err = v.ValidateUpdate(context.Background(), assignedAirSlice, reassignedAirSlice)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("slice partition update is not supported"))

			// N->0 update (scale down to zero / hibernation) is allowed even when ACTIVE and stamped with interconnect annotations
			activeAssignedAirSlice := assignedAirSlice.DeepCopy()
			activeAssignedAirSlice.Annotations[util.AIRInterconnectNameAnnotationKey] = testInterconnectName
			activeAssignedAirSlice.Annotations[util.AIRInterconnectZoneAnnotationKey] = testInterconnectZone
			activeAssignedAirSlice.Status.Conditions = []metav1.Condition{
				{
					Type:   slicev1beta1.SliceStateConditionType,
					Status: metav1.ConditionTrue,
					Reason: string(util.MMIGHealthStatusActive),
				},
			}
			scaledDownAirSlice := activeAssignedAirSlice.DeepCopy()
			scaledDownAirSlice.Spec.PartitionIds = nil
			_, err = v.ValidateUpdate(context.Background(), activeAssignedAirSlice, scaledDownAirSlice)
			Expect(err).NotTo(HaveOccurred())

			// 0->N reactivation after scale-down (when condition returns to SliceNotCreated) is allowed
			hibernatedAirSlice := scaledDownAirSlice.DeepCopy()
			hibernatedAirSlice.Status.Conditions = []metav1.Condition{
				{
					Type:   slicev1beta1.SliceStateConditionType,
					Status: metav1.ConditionUnknown,
					Reason: util.SliceNotCreated,
				},
			}
			reactivatedAirSlice := hibernatedAirSlice.DeepCopy()
			reactivatedAirSlice.Spec.PartitionIds = []string{"p2"}
			_, err = v.ValidateUpdate(context.Background(), hibernatedAirSlice, reactivatedAirSlice)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should let only the controller set, change or remove the AIR interconnect identity annotations", func() {
			v.EnableSliceUpdate = true
			v.SupportSubsliceUpdate = true

			notCreated := []metav1.Condition{{
				Type:   slicev1beta1.SliceStateConditionType,
				Status: metav1.ConditionUnknown,
				Reason: util.SliceNotCreated,
			}}
			airSlice := &slicev1beta1.Slice{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "air-identity",
					Annotations: map[string]string{util.ProvisioningBackendAnnotationKey: util.ProvisioningBackendAIR},
				},
				Spec:   slicev1beta1.SliceSpec{Type: slicev1beta1.TypeTpu7x, Topology: "2x2x2", PartitionIds: []string{"p1"}},
				Status: slicev1beta1.SliceStatus{Conditions: notCreated},
			}
			stamped := airSlice.DeepCopy()
			stamped.Annotations[util.AIRInterconnectNameAnnotationKey] = "victim-air"
			stamped.Annotations[util.AIRInterconnectZoneAnnotationKey] = "us-east1-b"

			// A user can't stamp an identity (e.g. pointing at another Slice's interconnect), even when the
			// controller would be allowed to.
			for _, ctx := range []context.Context{context.Background(), userContext("alice@example.com")} {
				_, err := v.ValidateUpdate(ctx, airSlice, stamped)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("AIR interconnect identity annotations are managed by the system"))
			}
			_, err := v.ValidateUpdate(controllerContext(), airSlice, stamped)
			Expect(err).NotTo(HaveOccurred())

			// Once the interconnect is gone after N->0, only the controller can clear both annotations.
			scaledDown := stamped.DeepCopy()
			scaledDown.Spec.PartitionIds = nil
			cleared := scaledDown.DeepCopy()
			delete(cleared.Annotations, util.AIRInterconnectNameAnnotationKey)
			delete(cleared.Annotations, util.AIRInterconnectZoneAnnotationKey)
			_, err = v.ValidateUpdate(userContext("alice@example.com"), scaledDown, cleared)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("AIR interconnect identity annotations are managed by the system"))
			_, err = v.ValidateUpdate(controllerContext(), scaledDown, cleared)
			Expect(err).NotTo(HaveOccurred())

			// Clearing only one of them, or clearing while partitions are still assigned, stays forbidden.
			nameOnlyCleared := scaledDown.DeepCopy()
			delete(nameOnlyCleared.Annotations, util.AIRInterconnectNameAnnotationKey)
			_, err = v.ValidateUpdate(controllerContext(), scaledDown, nameOnlyCleared)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("annotation is immutable"))
			clearedWithPartitions := stamped.DeepCopy()
			delete(clearedWithPartitions.Annotations, util.AIRInterconnectNameAnnotationKey)
			delete(clearedWithPartitions.Annotations, util.AIRInterconnectZoneAnnotationKey)
			_, err = v.ValidateUpdate(controllerContext(), stamped, clearedWithPartitions)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("annotation is immutable"))

			// After clearing, the controller can stamp a new identity in another zone on 0->N.
			reactivated := cleared.DeepCopy()
			reactivated.Spec.PartitionIds = []string{"p2"}
			restamped := reactivated.DeepCopy()
			restamped.Annotations[util.AIRInterconnectNameAnnotationKey] = "air-identity-new"
			restamped.Annotations[util.AIRInterconnectZoneAnnotationKey] = "us-central1-a"
			_, err = v.ValidateUpdate(controllerContext(), reactivated, restamped)
			Expect(err).NotTo(HaveOccurred())
		})
	})
})

const testControllerUsername = "system:slice-controller"

// controllerContext returns a context carrying an admission request from the slice controller's user.
func controllerContext() context.Context {
	return userContext(testControllerUsername)
}

func userContext(username string) context.Context {
	return admission.NewContextWithRequest(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{UserInfo: authenticationv1.UserInfo{Username: username}},
	})
}

var _ = Describe("Slice Webhook provisioning-backend annotation ownership", func() {
	var v *v1beta1.SliceCustomValidator
	newSlice := func(backend string) *slicev1beta1.Slice {
		s := &slicev1beta1.Slice{
			ObjectMeta: metav1.ObjectMeta{Name: "owned-slice"},
			Spec:       slicev1beta1.SliceSpec{Type: slicev1beta1.TypeTpu7x, Topology: "2x2x2", PartitionIds: []string{"p1"}},
		}
		if backend != "" {
			s.Annotations = map[string]string{util.ProvisioningBackendAnnotationKey: backend}
		}
		return s
	}
	BeforeEach(func() {
		v = &v1beta1.SliceCustomValidator{EnableSliceUpdate: true, ControllerUsername: testControllerUsername}
	})

	It("rejects users setting any provisioning backend on create, but allows Slices without it", func() {
		for _, backend := range []string{util.ProvisioningBackendAIR, util.ProvisioningBackendDS} {
			_, err := v.ValidateCreate(userContext("alice@example.com"), newSlice(backend))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("is managed by the system"))
			_, err = v.ValidateCreate(context.Background(), newSlice(backend))
			Expect(err).To(HaveOccurred(), "a request without admission info is not the controller's")
		}
		_, err := v.ValidateCreate(userContext("alice@example.com"), newSlice(""))
		Expect(err).NotTo(HaveOccurred())
	})

	It("lets only the controller stamp the backend on a Slice without one", func() {
		_, err := v.ValidateUpdate(userContext("system:serviceaccount:default:someone"), newSlice(""), newSlice(util.ProvisioningBackendAIR))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("is managed by the system"))

		_, err = v.ValidateUpdate(controllerContext(), newSlice(""), newSlice(util.ProvisioningBackendAIR))
		Expect(err).NotTo(HaveOccurred())
	})

	It("keeps the backend immutable once set, for users and the controller", func() {
		_, err := v.ValidateUpdate(userContext("alice@example.com"), newSlice(util.ProvisioningBackendAIR), newSlice(util.ProvisioningBackendDS))
		Expect(err).To(HaveOccurred())
		_, err = v.ValidateUpdate(userContext("alice@example.com"), newSlice(util.ProvisioningBackendAIR), newSlice(""))
		Expect(err).To(HaveOccurred())
		_, err = v.ValidateUpdate(controllerContext(), newSlice(util.ProvisioningBackendAIR), newSlice(util.ProvisioningBackendDS))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("immutable"))

		// Updates that don't touch the annotation are fine for anyone.
		updated := newSlice(util.ProvisioningBackendAIR)
		updated.Labels = map[string]string{"team": "x"}
		_, err = v.ValidateUpdate(userContext("alice@example.com"), newSlice(util.ProvisioningBackendAIR), updated)
		Expect(err).NotTo(HaveOccurred())
	})
})
