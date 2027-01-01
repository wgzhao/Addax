package worker

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"os/exec"
	"testing"

	"github.com/wgzhao/addax/internal/workerproto"
)

func TestExecuteJobRespectsInitialLogSeq(t *testing.T) {
	cases := []struct {
		name       string
		execID     string
		initialSeq int64
		wantFirst  int64
	}{
		{name: "continues after server logs", execID: "exec-pos", initialSeq: 3, wantFirst: 4},
		{name: "clamps negative initial seq", execID: "exec-neg", initialSeq: -2, wantFirst: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			agent, err := NewAgent(Config{
				ServerURL: "ws://127.0.0.1:1",
				WorkerID:  "w-seq",
				MaxSlots:  2,
				WorkDir:   t.TempDir(),
				Logger:    log.New(io.Discard, "", 0),
				CommandFactory: func(ctx context.Context, _, _ string, _ workerproto.DispatchExecPayload) *exec.Cmd {
					return exec.Command("sh", "-c", "echo first; echo second")
				},
			})
			if err != nil {
				t.Fatalf("NewAgent: %v", err)
			}

			agent.executeJob(workerproto.DispatchExecPayload{
				ExecutionID:   tc.execID,
				JobConfig:     json.RawMessage(`{}`),
				InitialLogSeq: tc.initialSeq,
			})

			agent.execMu.Lock()
			pending := agent.pending[tc.execID]
			agent.execMu.Unlock()
			if pending == nil {
				t.Fatalf("expected pending result for %s", tc.execID)
			}
			if len(pending.logs) == 0 {
				t.Fatalf("expected at least 1 log chunk, got none")
			}
			for i, chunk := range pending.logs {
				wantSeq := tc.wantFirst + int64(i)
				if chunk.Seq != wantSeq {
					t.Fatalf("chunk %d got seq %d, want %d", i, chunk.Seq, wantSeq)
				}
			}
		})
	}
}
