package checkpoint

import (
	"encoding/json"
	"testing"
	"time"

	"anyagent/pkg/ctxmgr/event"
)

func TestImageMetaFlatJSONAndConversions(t *testing.T) {
	now := time.Date(2026, 12, 2, 4, 0, 0, 0, time.UTC)
	meta := ImageMeta{
		CheckpointID: 17,
		OpType:       event.OpModel,
		Head:         true,
		HasWorkspace: true,
		HasRootfs:    true,
		ImageKey:     "checkpoints/t1/a1/ckpt-000017.tar.gz",
		ImageURL:     "http://filer/checkpoints/t1/a1/ckpt-000017.tar.gz",
		SizeBytes:    4096,
	}

	assertFlatKeys := func(t *testing.T, v any, extraKeys ...string) []byte {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("json.Unmarshal map: %v", err)
		}
		if _, nested := m["ImageMeta"]; nested {
			t.Fatalf("ImageMeta was nested instead of flattened: %s", raw)
		}
		want := append([]string{
			"checkpointID", "opType", "head", "hasWorkspace", "hasRootfs",
			"imageKey", "imageURL", "sizeBytes",
		}, extraKeys...)
		for _, k := range want {
			if _, ok := m[k]; !ok {
				t.Errorf("JSON %s missing top-level key %q", raw, k)
			}
		}
		return raw
	}

	storedRaw := assertFlatKeys(t, Stored{ImageMeta: meta, ContainerID: "cid-1", CreatedAt: now}, "containerID", "createdAt")
	var storedOut Stored
	if err := json.Unmarshal(storedRaw, &storedOut); err != nil {
		t.Fatalf("unmarshal Stored: %v", err)
	}
	if storedOut.ImageMeta != meta || storedOut.ContainerID != "cid-1" {
		t.Errorf("round-trip Stored = %+v", storedOut)
	}

	manifest := LatestManifest{
		ImageMeta:   meta,
		TenantID:    "t1",
		AgentID:     "a1",
		ContainerID: "cid-1",
		CreatedAt:   now,
	}
	manifestRaw := assertFlatKeys(t, manifest, "tenantID", "agentID", "containerID", "createdAt")
	var manifestOut LatestManifest
	if err := json.Unmarshal(manifestRaw, &manifestOut); err != nil {
		t.Fatalf("unmarshal LatestManifest: %v", err)
	}
	if manifestOut.ImageMeta != meta || manifestOut.TenantID != "t1" || manifestOut.AgentID != "a1" {
		t.Errorf("round-trip LatestManifest = %+v", manifestOut)
	}

	restored := manifest.ToRestored("cid-2")
	assertFlatKeys(t, restored, "agentID", "containerID", "restoredAt")
	if restored.ImageMeta != meta || restored.AgentID != "a1" || restored.ContainerID != "cid-2" {
		t.Errorf("LatestManifest.ToRestored = %+v", restored)
	}

	staged := manifest.ToStaged("/stage/mem")
	staged.WorkspaceDir = "/stage/ws"
	staged.RootfsDir = "/stage/rootfs"
	assertFlatKeys(t, staged, "agentID", "memoryDir", "workspaceDir", "rootfsDir", "stagedAt")

	fromStaged := staged.ToRestored("cid-3")
	if fromStaged.ImageMeta != meta || fromStaged.AgentID != "a1" || fromStaged.ContainerID != "cid-3" {
		t.Errorf("StagedRestore.ToRestored = %+v", fromStaged)
	}
}
