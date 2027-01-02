package jepsen

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestProxyMeshCloseAfterReregisteringNode(t *testing.T) {
	mesh := NewProxyMesh()
	var addresses []string
	for i := 0; i < 3; i++ {
		addr, err := mesh.RegisterNode(6, "127.0.0.106", "127.0.0.1:1")
		if err != nil {
			t.Fatalf("register node: %v", err)
		}
		addresses = append(addresses, addr)
	}

	done := make(chan struct{})
	go func() {
		mesh.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy mesh did not close after registering the same node repeatedly")
	}

	for _, addr := range addresses {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = conn.Close()
			t.Errorf("proxy listener %s still accepts connections after close", addr)
		} else {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				t.Errorf("connecting to closed proxy listener %s timed out", addr)
			}
		}
	}
}
