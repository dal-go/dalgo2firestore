package end2end

import (
	"bytes"
	"context"
	"fmt"
	"go/version"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
)

func newEmulatorClient(t *testing.T) *firestore.Client {
	t.Helper()
	jar := firestoreEmulatorJar(t)
	rules, err := filepath.Abs(filepath.Join("firebase", "firestore.rules"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	const host = "127.0.0.1"
	var ports [2]int
	var reservations [2]net.Listener
	for i := range reservations {
		reservation, err := net.Listen("tcp4", host+":0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reservation.Close() })
		reservations[i] = reservation
		ports[i] = reservation.Addr().(*net.TCPAddr).Port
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

	// Launch Java directly so the test owns the Firestore process. Firebase CLI
	// launches Java in a detached group, outside the CLI's shutdown boundary.
	cmd := exec.Command("java", "-Duser.language=en", "-jar", jar,
		"--host", host, "--port", fmt.Sprint(ports[0]), "--websocket_port", fmt.Sprint(ports[1]),
		"--project_id", project, "--rules", rules)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, output, output
	t.Logf("Starting disposable Firestore emulator on %s, ports %v (Firestore, WebSocket)", host, ports)
	for _, reservation := range reservations {
		if err := reservation.Close(); err != nil {
			t.Fatal(err)
		}
	}
	done, err := startEmulatorProcess(cmd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stopEmulatorProcess(cmd, done, 10*time.Second); err != nil {
			t.Errorf("stop Firestore emulator: %v", err)
		}
	})
	address := fmt.Sprintf("%s:%d", host, ports[0])
	waitForEmulator(t, output.Name(), address, done)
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

func firestoreEmulatorJar(t *testing.T) string {
	t.Helper()
	if jar := os.Getenv("FIRESTORE_EMULATOR_BINARY_PATH"); jar != "" {
		absolute, err := filepath.Abs(jar)
		if err != nil {
			t.Fatal(err)
		}
		return absolute
	}
	cache := os.Getenv("FIREBASE_EMULATORS_PATH")
	if cache == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		cache = filepath.Join(home, ".cache", "firebase", "emulators")
	}
	cache, err := filepath.Abs(cache)
	if err != nil {
		t.Fatal(err)
	}
	jar, err := newestEmulatorJar(cache)
	if err != nil {
		t.Fatal(err)
	}
	if jar != "" {
		return jar
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "firebase", "setup:emulators:firestore", "--non-interactive")
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), "FIREBASE_EMULATORS_PATH="+cache)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("cache Firestore emulator: %v\n%s", err, output)
	}
	jar, err = newestEmulatorJar(cache)
	if err != nil {
		t.Fatal(err)
	}
	if jar == "" {
		t.Fatal("Firebase CLI did not cache the Firestore emulator JAR")
	}
	return jar
}

func newestEmulatorJar(cache string) (string, error) {
	const prefix = "cloud-firestore-emulator-v"
	paths, err := filepath.Glob(filepath.Join(cache, prefix+"*.jar"))
	if err != nil {
		return "", err
	}
	var newest, newestVersion string
	for _, path := range paths {
		candidate := "go" + strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), prefix), ".jar")
		if version.IsValid(candidate) && version.Compare(candidate, newestVersion) > 0 {
			newest, newestVersion = path, candidate
		}
	}
	return newest, nil
}

func waitForEmulator(t *testing.T, output, address string, done <-chan error) {
	t.Helper()
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	ready := []byte("API endpoint: http://" + address)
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
			for line := range bytes.Lines(log) {
				if bytes.Equal(bytes.TrimSpace(line), ready) {
					return
				}
			}
		}
	}
}
