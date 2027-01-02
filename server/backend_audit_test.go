package server_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBackendValidationAndMetricsAndSSEShutdown(t *testing.T) {
	gAddr := reservePort(t)
	hAddr := reservePort(t)
	srv, err := server.Start(server.Config{
		ID:            1,
		Peers:         map[raft.NodeID]string{1: gAddr},
		DataDir:       filepath.Join(t.TempDir(), "n1"),
		GRPCAddr:      gAddr,
		HTTPAddr:      hAddr,
		TickInterval:  20 * time.Millisecond,
		ElectionTick:  5,
		HeartbeatTick: 1,
		Sync:          false,
	})
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	stopped := false
	defer func() {
		if !stopped {
			srv.Stop()
		}
	}()

	cli, err := client.New([]string{gAddr})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer func() { _ = cli.Close() }()

	// Wait for single-node leader.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := cli.Put(ctx, "init", []byte("ok"))
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 1. Empty key rejected immediately with InvalidArgument (client must not spin).
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t0 := time.Now()
	if err := cli.Put(ctx, "", []byte("v")); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Put empty key: got %v, want InvalidArgument", err)
	}
	if _, _, err := cli.Get(ctx, ""); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Get empty key: got %v, want InvalidArgument", err)
	}
	if _, err := cli.Delete(ctx, ""); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Delete empty key: got %v, want InvalidArgument", err)
	}
	if _, err := cli.CompareAndSwap(ctx, "", false, nil, []byte("v")); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CAS empty key: got %v, want InvalidArgument", err)
	}
	cancel()
	if elapsed := time.Since(t0); elapsed > time.Second {
		t.Fatalf("empty-key InvalidArgument took %v; client likely retried terminal error", elapsed)
	}

	// 2. HTTP validation edge cases.
	httpBase := "http://" + hAddr
	httpClient := &http.Client{Timeout: 5 * time.Second}

	for _, tc := range []struct {
		name   string
		method string
		path   string
		body   []byte
		want   int
	}{
		{"scan bad limit", http.MethodGet, "/v1/scan?limit=abc", nil, http.StatusBadRequest},
		{"scan negative limit", http.MethodGet, "/v1/scan?limit=-5", nil, http.StatusBadRequest},
		{"leader transfer bad json", http.MethodPost, "/v1/leader/transfer", []byte("{bad"), http.StatusBadRequest},
		{"put > 4MiB body", http.MethodPut, "/v1/kv/huge", bytes.Repeat([]byte("a"), 4*1024*1024+16), http.StatusRequestEntityTooLarge},
	} {
		req, err := http.NewRequest(tc.method, httpBase+tc.path, bytes.NewReader(tc.body))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s: status=%d, want %d", tc.name, resp.StatusCode, tc.want)
		}
	}

	// 3. MVCC metrics exposed on /metrics.
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	res, err := cli.Txn(ctx).Then(client.OpPut("txk", "txv")).Commit()
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if _, err := cli.ReadTxn(ctx, 0, []client.Op{client.OpGet("txk")}); err != nil {
		t.Fatalf("ReadTxn: %v", err)
	}
	if _, err := cli.Compact(ctx, res.Revision); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	cancel()

	resp, err := httpClient.Get(httpBase + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	metrics := string(body)
	for _, want := range []string{
		`quorumkv_kv_requests_total{op="txn"} 1`,
		`quorumkv_kv_requests_total{op="read_txn"} 1`,
		`quorumkv_kv_requests_total{op="compact"} 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("/metrics missing %q", want)
		}
	}

	// 4. Server.Stop() must not hang for 2s when an SSE stream is open.
	sseResp, err := http.Get(httpBase + "/debug/raft-events")
	if err != nil {
		t.Fatalf("open SSE: %v", err)
	}
	defer func() { _ = sseResp.Body.Close() }()
	// Read first line to ensure SSE handler is active.
	buf := make([]byte, 64)
	_, _ = sseResp.Body.Read(buf)

	stopStart := time.Now()
	srv.Stop()
	stopped = true
	if stopDur := time.Since(stopStart); stopDur > 800*time.Millisecond {
		t.Fatalf("Server.Stop() took %v with active SSE client (expected < 800ms)", stopDur)
	}
}
