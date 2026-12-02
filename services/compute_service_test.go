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

package services

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"

	previewcompute "google.golang.org/api/compute/v1.preview"
)

func TestInitComputeService_MockEndpoint(t *testing.T) {
	t.Parallel()
	svc, err := InitComputeService("", "http://localhost:8080")
	if err != nil {
		t.Fatalf("InitComputeService with mock endpoint failed: %v", err)
	}
	if svc == nil || svc.V1Service == nil || svc.AlphaService == nil ||
		svc.BetaService == nil || svc.PreviewService == nil {
		t.Fatalf("InitComputeService returned incomplete service: %+v", svc)
	}
}

func TestInitComputeService_Local(t *testing.T) {
	t.Parallel()
	svc, err := InitComputeService("local", "")
	if err != nil {
		t.Fatalf("InitComputeService with local failed: %v", err)
	}
	if svc == nil {
		t.Fatalf("InitComputeService returned nil service")
	}
}

func TestInitComputeService_ConfigFileWithToken(t *testing.T) {
	t.Parallel()
	tmpFile, err := os.CreateTemp("", "gce.conf")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer func() {
		_ = os.Remove(tmpFile.Name())
	}()

	configContent := `[global]
token-url = https://metadata.google.internal/token
token-body = sensitive-secret-token-body
`
	if _, err := tmpFile.Write([]byte(configContent)); err != nil {
		t.Fatalf("Failed to write config: %v", err)
	}
	_ = tmpFile.Close()

	svc, err := InitComputeService(tmpFile.Name(), "")
	if err != nil {
		t.Fatalf("InitComputeService with config file failed: %v", err)
	}
	if svc == nil {
		t.Fatalf("InitComputeService returned nil service")
	}
}

func TestInitComputeService_ConfigFileEmptyTokenURL(t *testing.T) {
	t.Parallel()
	tmpFile, err := os.CreateTemp("", "gce.conf")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer func() {
		_ = os.Remove(tmpFile.Name())
	}()

	configContent := `[global]
project-id = test-project
`
	if _, err := tmpFile.Write([]byte(configContent)); err != nil {
		t.Fatalf("Failed to write config: %v", err)
	}
	_ = tmpFile.Close()

	svc, err := InitComputeService(tmpFile.Name(), "")
	if err != nil {
		t.Fatalf("InitComputeService with empty tokenURL failed: %v", err)
	}
	if svc == nil {
		t.Fatalf("InitComputeService returned nil service")
	}
}

func TestInitComputeService_InvalidConfigFile(t *testing.T) {
	t.Parallel()
	tmpFile, err := os.CreateTemp("", "gce-invalid.conf")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer func() {
		_ = os.Remove(tmpFile.Name())
	}()

	invalidContent := `[global
invalid ini syntax
`
	if _, err := tmpFile.Write([]byte(invalidContent)); err != nil {
		t.Fatalf("Failed to write config: %v", err)
	}
	_ = tmpFile.Close()

	_, err = InitComputeService(tmpFile.Name(), "")
	if err == nil {
		t.Fatal("Expected error for invalid config file, got nil")
	}
}

const (
	wantPreviewAPIVersion = "2026-10-01-preview"
	testSubblockURL       = "projects/proj/zones/us-central1-a/reservations/res-1/" +
		"reservationBlocks/b0/reservationSubBlocks/sb0"
	testInterconnectURL = "projects/proj/zones/us-central1-a/acceleratorInterconnects/air-1"
	testAIRBasePath     = "/projects/proj/zones/us-central1-a/acceleratorInterconnects"

	goldenInsertRequestJSON = `{
		"resource": {
			"name": "air-1",
			"description": "slice-uid-123",
			"acceleratorTopology": "2x2x2",
			"reactivationMode": "MANUAL",
			"params": {
				"capacityPool": {
					"partitionIds": ["sb0-p0"]
				}
			}
		}
	}`
	goldenInsertResponseJSON = `{
		"kind": "compute#operation",
		"name": "op-insert",
		"operationType": "insert",
		"status": "RUNNING"
	}`
	goldenGetResponseJSON = `{
		"name": "air-1",
		"description": "slice-uid-123",
		"acceleratorTopology": "2x2x2",
		"reactivationMode": "MANUAL",
		"params": {
			"capacityPool": {
				"partitionIds": ["sb0-p0"]
			}
		},
		"status": {
			"state": "FAILED",
			"stateDetails": {
				"error": {
					"errors": [
						{
							"code": "HARDWARE_FAILURE",
							"message": "interconnect link down"
						}
					]
				}
			}
		}
	}`
	goldenQueryFormabilityRequestJSON = `{
  "subblocks": [
    "projects/proj/zones/us-central1-a/reservations/res-1/reservationBlocks/b0/reservationSubBlocks/sb0"
  ]
}`
	goldenQueryFormabilityResponseJSON = `{
  "items": [
    {
      "partitionId": "sb0-p0",
      "subblock": "projects/proj/zones/us-central1-a/reservations/res-1/reservationBlocks/b0/reservationSubBlocks/sb0",
      "acceleratorTopology": "2x2x2",
      "status": {
        "infrastructureHealth": "HEALTHY",
        "instanceState": "RUNNING",
        "usageState": "IN_USE",
        "acceleratorInterconnect": "projects/proj/zones/us-central1-a/acceleratorInterconnects/air-1"
      }
    }
  ],
  "nextPageToken": "next-token-3"
}`
	goldenDeleteResponseJSON = `{
		"kind": "compute#operation",
		"name": "op-delete",
		"operationType": "delete",
		"status": "RUNNING"
	}`
)

type capturedHTTPRequest struct {
	apiVersion string
	queryParam string
	body       string
}

type airTestCapture struct {
	insertReq capturedHTTPRequest
	getReq    capturedHTTPRequest
	qfReq     capturedHTTPRequest
	deleteReq capturedHTTPRequest
}

func assertGoldenJSONEqual(t *testing.T, label, gotRaw, wantGolden string) {
	t.Helper()
	var gotObj, wantObj any
	if err := json.Unmarshal([]byte(gotRaw), &gotObj); err != nil {
		t.Fatalf("%s: failed to unmarshal actual JSON %q: %v", label, gotRaw, err)
	}
	if err := json.Unmarshal([]byte(wantGolden), &wantObj); err != nil {
		t.Fatalf("%s: failed to unmarshal golden JSON %q: %v", label, wantGolden, err)
	}
	if !reflect.DeepEqual(gotObj, wantObj) {
		t.Fatalf("%s: JSON mismatch\ngot:  %s\nwant: %s", label, gotRaw, wantGolden)
	}
}

func newAIRMockServer(capture *airTestCapture) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		apiVer := r.Header.Get("X-Goog-Api-Version")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == testAIRBasePath:
			capture.insertReq = capturedHTTPRequest{apiVer, r.URL.Query().Get("requestId"), string(bodyBytes)}
			_, _ = w.Write([]byte(goldenInsertResponseJSON))
		case r.Method == http.MethodGet && r.URL.Path == testAIRBasePath+"/air-1":
			capture.getReq = capturedHTTPRequest{apiVer, "", string(bodyBytes)}
			_, _ = w.Write([]byte(goldenGetResponseJSON))
		case r.Method == http.MethodPost && r.URL.Path == testAIRBasePath+":queryFormability":
			capture.qfReq = capturedHTTPRequest{apiVer, r.URL.Query().Get("pageToken"), string(bodyBytes)}
			_, _ = w.Write([]byte(goldenQueryFormabilityResponseJSON))
		case r.Method == http.MethodDelete && r.URL.Path == testAIRBasePath+"/air-1":
			capture.deleteReq = capturedHTTPRequest{apiVer, r.URL.Query().Get("requestId"), string(bodyBytes)}
			_, _ = w.Write([]byte(goldenDeleteResponseJSON))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func verifyAIRInsert(ctx context.Context, t *testing.T, svc *ComputeService, capture *airTestCapture) {
	t.Helper()
	insertReq := &previewcompute.AcceleratorInterconnectsInsertRequest{
		Resource: &previewcompute.AcceleratorInterconnect{
			Name:                "air-1",
			Description:         "slice-uid-123",
			AcceleratorTopology: "2x2x2",
			ReactivationMode:    AIRReactivationModeManual,
			Params: &previewcompute.AcceleratorInterconnectParams{
				CapacityPool: &previewcompute.CapacityPool{
					PartitionIds: []string{"sb0-p0"},
				},
			},
		},
	}
	op, err := svc.InsertAcceleratorInterconnect(ctx, "proj", "us-central1-a", insertReq, "req-1")
	if err != nil {
		t.Fatalf("InsertAcceleratorInterconnect failed: %v", err)
	}
	if capture.insertReq.apiVersion != wantPreviewAPIVersion || capture.insertReq.queryParam != "req-1" {
		t.Fatalf("Insert request metadata mismatch: %+v", capture.insertReq)
	}
	assertGoldenJSONEqual(t, "InsertAcceleratorInterconnect request", capture.insertReq.body, goldenInsertRequestJSON)
	if op.Name != "op-insert" || op.Status != "RUNNING" || op.OperationType != "insert" {
		t.Fatalf("Unexpected insert operation response: %+v", op)
	}
}

func verifyAIRGet(ctx context.Context, t *testing.T, svc *ComputeService, capture *airTestCapture) {
	t.Helper()
	air, err := svc.GetAcceleratorInterconnect(ctx, "proj", "us-central1-a", "air-1")
	if err != nil {
		t.Fatalf("GetAcceleratorInterconnect failed: %v", err)
	}
	if capture.getReq.apiVersion != wantPreviewAPIVersion || capture.getReq.body != "" {
		t.Fatalf("Get request metadata mismatch: %+v", capture.getReq)
	}
	var wantAir previewcompute.AcceleratorInterconnect
	if err := json.Unmarshal([]byte(goldenGetResponseJSON), &wantAir); err != nil {
		t.Fatalf("Failed to unmarshal goldenGetResponseJSON: %v", err)
	}
	wantAir.ServerResponse = air.ServerResponse
	if !reflect.DeepEqual(air, &wantAir) {
		t.Fatalf("GetAcceleratorInterconnect parsed response mismatch: got %+v, want %+v", air, &wantAir)
	}
	errs := air.Status.StateDetails.Error.Errors
	if len(errs) != 1 || errs[0].Code != "HARDWARE_FAILURE" || errs[0].Message != "interconnect link down" {
		t.Fatalf("Unexpected status stateDetails errors: %+v", errs)
	}
}

func verifyAIRQueryFormability(ctx context.Context, t *testing.T, svc *ComputeService, capture *airTestCapture) {
	t.Helper()
	qfReq := &previewcompute.QueryFormabilityRequest{
		Subblocks: []string{testSubblockURL},
	}
	qf, err := svc.QueryFormability(ctx, "proj", "us-central1-a", qfReq, "page-2")
	if err != nil {
		t.Fatalf("QueryFormability failed: %v", err)
	}
	if capture.qfReq.apiVersion != wantPreviewAPIVersion || capture.qfReq.queryParam != "page-2" {
		t.Fatalf("QueryFormability request metadata mismatch: %+v", capture.qfReq)
	}
	assertGoldenJSONEqual(t, "QueryFormability request", capture.qfReq.body, goldenQueryFormabilityRequestJSON)
	wantQF := &previewcompute.QueryFormabilityResponse{
		NextPageToken: "next-token-3",
		Items: []*previewcompute.PartitionFormability{
			{
				PartitionId:         "sb0-p0",
				Subblock:            testSubblockURL,
				AcceleratorTopology: "2x2x2",
				Status: &previewcompute.PartitionFormabilityStatus{
					InfrastructureHealth:    AIRInfrastructureHealthHealthy,
					InstanceState:           AIRInstanceStateRunning,
					UsageState:              AIRUsageStateInUse,
					AcceleratorInterconnect: testInterconnectURL,
				},
			},
		},
	}
	wantQF.ServerResponse = qf.ServerResponse
	if !reflect.DeepEqual(qf, wantQF) {
		t.Fatalf("QueryFormability response mismatch: got %+v, want %+v", qf, wantQF)
	}
}

func verifyAIRDelete(ctx context.Context, t *testing.T, svc *ComputeService, capture *airTestCapture) {
	t.Helper()
	delOp, err := svc.DeleteAcceleratorInterconnect(ctx, "proj", "us-central1-a", "air-1", "req-2")
	if err != nil {
		t.Fatalf("DeleteAcceleratorInterconnect failed: %v", err)
	}
	if capture.deleteReq.apiVersion != wantPreviewAPIVersion ||
		capture.deleteReq.queryParam != "req-2" ||
		capture.deleteReq.body != "" {
		t.Fatalf("Delete request metadata mismatch: %+v", capture.deleteReq)
	}
	if delOp.Name != "op-delete" || delOp.Status != "RUNNING" || delOp.OperationType != "delete" {
		t.Fatalf("Unexpected delete operation response: %+v", delOp)
	}
}

func TestComputeService_AIRMethods(t *testing.T) {
	t.Parallel()
	var capture airTestCapture
	srv := newAIRMockServer(&capture)
	defer srv.Close()

	svc, err := InitComputeService("", srv.URL)
	if err != nil {
		t.Fatalf("InitComputeService failed: %v", err)
	}
	ctx := context.Background()

	verifyAIRInsert(ctx, t, svc, &capture)
	verifyAIRGet(ctx, t, svc, &capture)
	verifyAIRQueryFormability(ctx, t, svc, &capture)
	verifyAIRDelete(ctx, t, svc, &capture)
}
