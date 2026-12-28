//go:build !unix

package end2end

import (
	"errors"
	"os"
	"os/exec"
	"time"
)

func configureEmulatorProcess(_ *exec.Cmd) {}

func stopEmulatorProcess(cmd *exec.Cmd, done <-chan error, _ time.Duration) error {
	if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	if err := <-done; err != nil {
		// Kill reports an unsuccessful exit through Wait on these platforms.
		var exited *exec.ExitError
		if !errors.As(err, &exited) {
			return err
		}
	}
	return nil
}
