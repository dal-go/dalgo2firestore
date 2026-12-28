package end2end

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
)

func newEmulatorClient(t *testing.T) *firestore.Client {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("firebase")); err != nil {
		t.Fatal(err)
	}
	const host = "127.0.0.1"
	var ports [4]int
	listeners := make([]net.Listener, 0, len(ports))
	for i := range ports {
		listener, err := net.Listen("tcp4", host+":0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		listeners = append(listeners, listener)
		ports[i] = listener.Addr().(*net.TCPAddr).Port
	}

	configPath := filepath.Join(dir, "firebase.json")
	rawConfig, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Firestore json.RawMessage           `json:"firestore"`
		Emulators map[string]map[string]any `json:"emulators"`
	}
	if err := json.Unmarshal(rawConfig, &config); err != nil {
		t.Fatal(err)
	}
	config.Emulators["firestore"] = map[string]any{"host": host, "port": ports[0], "websocketPort": ports[1]}
	config.Emulators["hub"] = map[string]any{"host": host, "port": ports[2]}
	config.Emulators["logging"] = map[string]any{"host": host, "port": ports[3]}
	rawConfig, err = json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, rawConfig, 0600); err != nil {
		t.Fatal(err)
	}
	project := fmt.Sprintf("demo-dalgo-%d-%d", os.Getpid(), ports[0])
	output, err := os.Create(filepath.Join(dir, "emulator.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := output.Close(); err != nil {
			t.Error(err)
		}
	}()

	// This test owns the CLI and its emulators. Signal the CLI and wait for it
	// to shut down its children before the test's temporary directory is removed.
	ctx, stop := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, "firebase", "emulators:start", "--only", "firestore", "--project", project, "--non-interactive")
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, output, output
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 10 * time.Second
	t.Logf("Starting disposable Firebase emulator on %s, ports %v (Firestore, WebSocket, hub, logging)", host, ports)
	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			stop()
			t.Fatal(err)
		}
	}
	if err := cmd.Start(); err != nil {
		stop()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("stop Firestore emulator: %v", err)
		}
	})
	address := fmt.Sprintf("%s:%d", host, ports[0])
	waitForEmulator(t, output.Name(), done)
	t.Setenv("FIRESTORE_EMULATOR_HOST", address)
	client, err := firestore.NewClient(t.Context(), project)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func waitForEmulator(t *testing.T, output string, done <-chan error) {
	t.Helper()
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case err := <-done:
			log, _ := os.ReadFile(output)
			t.Fatalf("Firestore emulator exited before readiness: %v\n%s", err, log)
		case <-deadline.C:
			log, _ := os.ReadFile(output)
			t.Fatalf("timed out starting Firestore emulator:\n%s", log)
		case <-poll.C:
			log, err := os.ReadFile(output)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(log, []byte("All emulators ready!")) {
				return
			}
		}
	}
}
