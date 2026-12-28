package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"angryduck/internal/worker"
)

// containerd is pointed at the mirror's port only while the mirror has it.
func TestServeMirrorWaitsForItsPort(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr, dir := taken.Addr().String(), t.TempDir()
	killed := &worker.HostsConfig{ConfigDir: dir, Mirror: addr, Extra: []string{"r.example.com"}}
	killed.Sync(nil, true)
	file := filepath.Join(dir, "r.example.com", "hosts.toml")
	if _, err := os.Stat(file); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv, up := &http.Server{Addr: addr}, make(chan struct{})
	defer srv.Close()
	go serveMirror(ctx, "n1", srv, &worker.HostsConfig{ConfigDir: dir, Mirror: addr}, up)
	for i := 0; ; i++ {
		if _, err := os.Stat(file); os.IsNotExist(err) {
			break
		}
		if i == 100 {
			t.Fatal("containerd still asks whatever holds the port")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-up:
		t.Fatal("up while the port is taken")
	default:
	}
	taken.Close()
	select {
	case <-up:
	case <-time.After(5 * time.Second):
		t.Fatal("didn't take the port once it was free")
	}
}
