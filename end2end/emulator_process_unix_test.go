//go:build unix

package end2end

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

var errEmulatorStopTimeout = errors.New("emulator process did not shut down before the deadline")

func configureEmulatorProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func killEmulatorProcesses(cmd *exec.Cmd) error {
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

func stopEmulatorProcess(cmd *exec.Cmd, done <-chan error, grace time.Duration) error {
	if err := cmd.Process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return forceStopEmulatorProcess(cmd, done, err)
	}
	deadline := time.NewTimer(grace)
	defer deadline.Stop()
	select {
	case err := <-done:
		return errors.Join(unexpectedEmulatorExit(err, syscall.SIGINT), killEmulatorProcesses(cmd))
	case <-deadline.C:
		return forceStopEmulatorProcess(cmd, done, errEmulatorStopTimeout)
	}
}

func forceStopEmulatorProcess(cmd *exec.Cmd, done <-chan error, cause error) error {
	if err := killEmulatorProcesses(cmd); err != nil {
		return errors.Join(cause, err)
	}
	if err := unexpectedEmulatorExit(<-done, syscall.SIGKILL); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func unexpectedEmulatorExit(err error, signal syscall.Signal) error {
	var exited *exec.ExitError
	if errors.As(err, &exited) {
		status := exited.Sys().(syscall.WaitStatus)
		if status.Signal() == signal || status.ExitStatus() == 128+int(signal) {
			return nil
		}
	}
	return err
}

func TestEmulatorForcedShutdownReleasesChildListener(t *testing.T) {
	const readyEnv = "DALGO_TEST_EMULATOR_CHILD_READY"
	if readyFile := os.Getenv(readyEnv); readyFile != "" {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(readyFile, []byte(listener.Addr().String()), 0600); err != nil {
			t.Fatal(err)
		}
		conn, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Close()
		_ = listener.Close()
		return
	}

	// The shell is the stalled CLI stand-in. Its child owns the loopback
	// listener. The test only signals the group it creates for this fixture.
	readyFile := filepath.Join(t.TempDir(), "ready")
	testBinary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", `trap '' INT; "$1" -test.run=^TestEmulatorForcedShutdownReleasesChildListener$ & wait`, "emulator-owner", testBinary)
	cmd.Env = append(os.Environ(), readyEnv+"="+readyFile)
	done, err := startEmulatorProcess(cmd)
	if err != nil {
		t.Fatal(err)
	}
	stopped := false
	defer func() {
		if !stopped {
			if err := killEmulatorProcesses(cmd); err != nil {
				t.Error(err)
				return
			}
			if err := unexpectedEmulatorExit(<-done, syscall.SIGKILL); err != nil {
				t.Error(err)
			}
		}
	}()

	until := time.Now().Add(5 * time.Second)
	var address string
	for time.Now().Before(until) {
		ready, err := os.ReadFile(readyFile)
		if err == nil && len(ready) > 0 {
			address = string(ready)
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if address == "" {
		t.Fatal("the test-owned child never bound its listener")
	}
	if err := stopEmulatorProcess(cmd, done, 50*time.Millisecond); err != errEmulatorStopTimeout {
		t.Fatalf("expected forced shutdown of stalled owner, got %v", err)
	}
	stopped = true
	until = time.Now().Add(5 * time.Second)
	for time.Now().Before(until) {
		listener, err := net.Listen("tcp4", address)
		if err == nil {
			if err := listener.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the forced shutdown left the child listener open")
}
