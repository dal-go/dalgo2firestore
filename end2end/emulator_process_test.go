package end2end

import "os/exec"

func startEmulatorProcess(cmd *exec.Cmd) (<-chan error, error) {
	configureEmulatorProcess(cmd)
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
		close(done)
	}()
	return done, nil
}
