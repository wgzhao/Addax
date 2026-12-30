package workerproto

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestWebSocketRoundTripAndLargePayload(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := Upgrade(w, r)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			var env Envelope
			if err := conn.ReadJSON(&env); err != nil {
				return
			}
			if err := conn.WriteJSON(env); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	if _, err := Dial(context.Background(), srv.URL, nil); err == nil {
		t.Fatalf("expected unauthorized dial to fail")
	}

	headers := http.Header{}
	headers.Set("Authorization", "Bearer secret-token")
	conn, err := Dial(context.Background(), srv.URL, headers)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	if err := conn.Ping([]byte("hi")); err != nil {
		t.Fatalf("ping failed: %v", err)
	}

	payloads := []string{
		`{"msg":"small"}`,
		`{"msg":"` + strings.Repeat("a", 500) + `"}`,
		`{"msg":"` + strings.Repeat("b", 80000) + `"}`,
	}

	var wg sync.WaitGroup
	for i, p := range payloads {
		wg.Add(1)
		go func(idx int, body string) {
			defer wg.Done()
			if err := conn.WriteJSON(Envelope{
				Type:      TypeLogChunk,
				RequestID: "req",
				Timestamp: int64(idx),
				Payload:   []byte(body),
			}); err != nil {
				t.Errorf("write %d failed: %v", idx, err)
			}
		}(i, p)
	}
	wg.Wait()

	received := 0
	for range payloads {
		var got Envelope
		if err := conn.ReadJSON(&got); err != nil {
			t.Fatalf("read failed: %v", err)
		}
		if got.Type != TypeLogChunk {
			t.Fatalf("unexpected type %q", got.Type)
		}
		received++
	}
	if received != len(payloads) {
		t.Fatalf("expected %d messages, got %d", len(payloads), received)
	}
}

func TestParseAndMatchLabels(t *testing.T) {
	labels := ParseLabels("zone=finance, has-kerberos, env = prod ")
	if labels["zone"] != "finance" || labels["has-kerberos"] != "true" || labels["env"] != "prod" {
		t.Fatalf("unexpected labels: %#v", labels)
	}
	if !MatchLabels(labels, map[string]string{"zone": "finance"}) {
		t.Fatalf("expected labels to match")
	}
	if MatchLabels(labels, map[string]string{"zone": "dmz"}) {
		t.Fatalf("expected labels not to match")
	}
}
