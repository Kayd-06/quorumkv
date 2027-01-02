package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/client"
)

func TestMVCCAPIThreeNodeCluster(t *testing.T) {
	tmpDir := t.TempDir()
	binPath := filepath.Join(tmpDir, "quorumkv")
	buildCmd := exec.Command("go", "build", "-o", binPath, "../cmd/quorumkv")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build quorumkv binary: %v: %s", err, out)
	}

	grpcPorts := []int{freePort(t), freePort(t), freePort(t)}
	httpPorts := []int{freePort(t), freePort(t), freePort(t)}
	grpcAddrs := []string{
		fmt.Sprintf("127.0.0.1:%d", grpcPorts[0]),
		fmt.Sprintf("127.0.0.1:%d", grpcPorts[1]),
		fmt.Sprintf("127.0.0.1:%d", grpcPorts[2]),
	}
	httpAddrs := []string{
		fmt.Sprintf("127.0.0.1:%d", httpPorts[0]),
		fmt.Sprintf("127.0.0.1:%d", httpPorts[1]),
		fmt.Sprintf("127.0.0.1:%d", httpPorts[2]),
	}
	peersArg := fmt.Sprintf("1=%s,2=%s,3=%s", grpcAddrs[0], grpcAddrs[1], grpcAddrs[2])

	procs := make([]*exec.Cmd, 3)
	defer func() {
		for _, p := range procs {
			if p != nil && p.Process != nil {
				_ = p.Process.Kill()
				_, _ = p.Process.Wait()
			}
		}
	}()
	for i := range 3 {
		cmd := exec.Command(binPath,
			fmt.Sprintf("--id=%d", i+1),
			"--peers="+peersArg,
			"--data-dir="+filepath.Join(tmpDir, fmt.Sprintf("node%d", i+1)),
			"--grpc-addr="+grpcAddrs[i],
			"--http-addr="+httpAddrs[i],
			"--tick-ms=30",
			"--election-ticks=10",
			"--heartbeat-ticks=1",
			"--snapshot-threshold=1000",
			"--sync=true",
		)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("start node %d: %v", i+1, err)
		}
		procs[i] = cmd
	}

	cl, err := client.New(grpcAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	waitForLeader(t, cl, grpcAddrs, 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := cl.Put(ctx, "acct:a", []byte("100")); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if err := cl.Put(ctx, "acct:b", []byte("50")); err != nil {
		t.Fatalf("put b: %v", err)
	}
	a0, err := cl.GetWithRevision(ctx, "acct:a")
	if err != nil {
		t.Fatal(err)
	}
	b0, err := cl.GetWithRevision(ctx, "acct:b")
	if err != nil {
		t.Fatal(err)
	}
	if !a0.Found || string(a0.KV.Value) != "100" || a0.KV.Version != 1 {
		t.Fatalf("acct:a after put = %+v", a0)
	}
	revBefore := a0.Revision
	if b0.Revision != revBefore {
		// b was written after a, so latest revision is b's.
		revBefore = b0.Revision
	}
	histA := a0.KV.ModRevision
	if histA == 0 {
		t.Fatalf("missing mod revision on acct:a: %+v", a0)
	}

	xfer, err := cl.Txn(ctx).
		If(client.Value("acct:a", "=", "100"), client.Value("acct:b", "=", "50")).
		Then(client.OpPut("acct:a", "70"), client.OpPut("acct:b", "80")).
		Else(client.OpGet("acct:a")).
		Commit()
	if err != nil {
		t.Fatalf("transfer txn: %v", err)
	}
	if !xfer.Succeeded {
		t.Fatalf("transfer txn failed compares: %+v", xfer)
	}
	if xfer.Revision <= revBefore {
		t.Fatalf("transfer revision %d did not advance past %d", xfer.Revision, revBefore)
	}
	transferRev := xfer.Revision

	fail, err := cl.Txn(ctx).
		If(client.Value("acct:a", "=", "100")).
		Then(client.OpPut("acct:a", "0")).
		Else(client.OpGet("acct:a"), client.OpGet("acct:b")).
		Commit()
	if err != nil {
		t.Fatalf("failing txn: %v", err)
	}
	if fail.Succeeded {
		t.Fatalf("expected compare failure, got %+v", fail)
	}
	if len(fail.Responses) != 2 || string(fail.Responses[0].KV.Value) != "70" || string(fail.Responses[1].KV.Value) != "80" {
		t.Fatalf("else branch responses = %+v", fail.Responses)
	}

	nowA, err := cl.GetWithRevision(ctx, "acct:a")
	if err != nil {
		t.Fatal(err)
	}
	if string(nowA.KV.Value) != "70" {
		t.Fatalf("acct:a now = %q, want 70", nowA.KV.Value)
	}

	oldA, err := cl.GetWithRevision(ctx, "acct:a", client.WithRevision(histA))
	if err != nil {
		t.Fatalf("historical get: %v", err)
	}
	if !oldA.Found || string(oldA.KV.Value) != "100" || oldA.Revision != histA {
		t.Fatalf("historical acct:a at %d = %+v, want 100", histA, oldA)
	}

	hist, err := cl.ReadTxn(ctx, histA, []client.Op{client.OpGet("acct:a"), client.OpGet("acct:b")})
	if err != nil {
		t.Fatalf("read txn: %v", err)
	}
	if hist.Revision != histA || len(hist.Responses) != 2 {
		t.Fatalf("read txn = %+v", hist)
	}
	if string(hist.Responses[0].KV.Value) != "100" {
		t.Fatalf("read txn acct:a = %q, want 100", hist.Responses[0].KV.Value)
	}
	if hist.Responses[1].Found {
		t.Fatalf("acct:b should not exist at revision %d, got %+v", histA, hist.Responses[1])
	}

	scan, err := cl.ScanWithRevision(ctx, "acct:", "", "", 0, client.WithRevision(transferRev))
	if err != nil {
		t.Fatalf("historical scan: %v", err)
	}
	if scan.Revision != transferRev || len(scan.Items) != 2 {
		t.Fatalf("scan at %d = %+v", transferRev, scan)
	}

	_, err = cl.GetWithRevision(ctx, "acct:a", client.WithRevision(nowA.Revision+1000))
	if !errors.Is(err, client.ErrFutureRevision) {
		t.Fatalf("future revision error = %v, want ErrFutureRevision", err)
	}

	comp, err := cl.Compact(ctx, transferRev)
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if comp.CompactedRevision != transferRev {
		t.Fatalf("compacted revision = %d, want %d", comp.CompactedRevision, transferRev)
	}

	_, err = cl.GetWithRevision(ctx, "acct:a", client.WithRevision(histA))
	if !errors.Is(err, client.ErrCompacted) {
		t.Fatalf("compacted historical get = %v, want ErrCompacted", err)
	}
	_, err = cl.ScanWithRevision(ctx, "acct:", "", "", 0, client.WithRevision(histA))
	if !errors.Is(err, client.ErrCompacted) {
		t.Fatalf("compacted historical scan = %v, want ErrCompacted", err)
	}
	_, err = cl.ReadTxn(ctx, histA, []client.Op{client.OpGet("acct:a")})
	if !errors.Is(err, client.ErrCompacted) {
		t.Fatalf("compacted read txn = %v, want ErrCompacted", err)
	}
	_, err = cl.Compact(ctx, histA)
	if !errors.Is(err, client.ErrCompacted) {
		t.Fatalf("recompact earlier revision = %v, want ErrCompacted", err)
	}

	still, err := cl.GetWithRevision(ctx, "acct:a", client.WithRevision(transferRev))
	if err != nil {
		t.Fatalf("get at compaction floor: %v", err)
	}
	if string(still.KV.Value) != "70" {
		t.Fatalf("value at compaction floor = %q, want 70", still.KV.Value)
	}

	// HTTP gateway: historical read after compaction returns 410 Gone.
	base := "http://" + httpAddrs[0]
	resp, err := http.Get(fmt.Sprintf("%s/v1/kv/acct:a?rev=%d", base, histA))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusGone {
		t.Fatalf("HTTP compacted get status = %d body=%s, want 410", resp.StatusCode, body)
	}

	payload := []byte(`{"compare":[{"key":"acct:a","target":"value","op":"=","value":"70"}],"then":[{"type":"put","key":"acct:a","value":"60"},{"type":"put","key":"acct:b","value":"90"}],"else":[{"type":"get","key":"acct:a"}]}`)
	resp, err = http.Post(base+"/v1/txn", "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP txn status = %d body=%s", resp.StatusCode, body)
	}
	var txnBody struct {
		Succeeded bool   `json:"succeeded"`
		Revision  uint64 `json:"revision"`
	}
	if err := json.Unmarshal(body, &txnBody); err != nil {
		t.Fatal(err)
	}
	if !txnBody.Succeeded || txnBody.Revision == 0 {
		t.Fatalf("HTTP txn body = %s", body)
	}

	resp, err = http.Get(base + "/v1/kv/acct:a")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var got struct {
		Value    string `json:"value"`
		Revision uint64 `json:"revision"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.Value != "60" || got.Revision == 0 {
		t.Fatalf("HTTP get after txn = %s", body)
	}
}
