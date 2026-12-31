package api

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestNodeWeightsSettingsValidationAndAtomicity(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "node-weights-api.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	// 1. Default GET returns NODE_WEIGHTS={}.
	getRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/settings", "", nil)
	if getRec.Code != http.StatusOK {
		t.Fatalf("get settings failed: %d %s", getRec.Code, getRec.Body.String())
	}
	var getResp struct {
		Settings map[string]string `json:"settings"`
	}
	_ = json.Unmarshal(getRec.Body.Bytes(), &getResp)
	if getResp.Settings[store.SettingNodeWeights] != "{}" {
		t.Fatalf("expected default NODE_WEIGHTS='{}', got %q", getResp.Settings[store.SettingNodeWeights])
	}

	// 2. Reject invalid NODE_WEIGHTS without partially updating SWITCH_TIME.
	badRec := doJSONReq(t, srv, http.MethodPut, "/api/v1/settings", "", map[string]any{
		"SWITCH_TIME":  "18:00",
		"NODE_WEIGHTS": `{"host-a": 1.5}`,
	})
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for out-of-range weight, got %d %s", badRec.Code, badRec.Body.String())
	}
	sw, _ := st.GetSysItem(context.Background(), store.DictCodeSystemConfig, store.SettingSwitchTime)
	if sw.ItemValue != store.DefaultSwitchTime {
		t.Fatalf("rejected update must not mutate SWITCH_TIME, got %q", sw.ItemValue)
	}

	// 3. Valid NODE_WEIGHTS is normalized and sorted.
	okRec := doJSONReq(t, srv, http.MethodPut, "/api/v1/settings", "", map[string]any{
		"NODE_WEIGHTS": `{"host-b": 0.5, "host-a": 0.25}`,
	})
	if okRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid NODE_WEIGHTS, got %d %s", okRec.Code, okRec.Body.String())
	}
	nw, err := st.GetSysItem(context.Background(), store.DictCodeSystemConfig, store.SettingNodeWeights)
	if err != nil || nw.ItemValue != `{"host-a":0.25,"host-b":0.5}` {
		t.Fatalf("unexpected persisted NODE_WEIGHTS: %+v err=%v", nw, err)
	}

	// 4. Legacy dict endpoint enforces the same validation.
	dictBad := doJSONReq(t, srv, http.MethodPut, "/api/v1/dicts/1000/items/NODE_WEIGHTS", "", map[string]any{
		"itemValue": `["bad"]`,
	})
	if dictBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 from dict endpoint for invalid NODE_WEIGHTS, got %d", dictBad.Code)
	}
	dictOk := doJSONReq(t, srv, http.MethodPut, "/api/v1/dicts/1000/items/NODE_WEIGHTS", "", map[string]any{
		"itemValue": `{"host-z": 0.8}`,
	})
	if dictOk.Code != http.StatusOK {
		t.Fatalf("expected 200 from dict endpoint for valid NODE_WEIGHTS, got %d %s", dictOk.Code, dictOk.Body.String())
	}
}
