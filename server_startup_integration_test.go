package integration_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"tree_nity/src/exitcode"
	"tree_nity/src/ipc"
)

// TestServerCleansQueueWhenStdoutHasNoReader checks startup failure cleanup.
func TestServerCleansQueueWhenStdoutHasNoReader(t *testing.T) {
	server := buildIntegrationBinary(t, "server")
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe(server stdout) error = %v, want nil", err)
	}
	if err := reader.Close(); err != nil {
		closeErr := writer.Close()
		t.Fatalf("Close(stdout reader) error = %v, writer close error = %v, want nil", err, closeErr)
	}

	command := exec.CommandContext(ctx, server)
	var stderr bytes.Buffer
	command.Stdout, command.Stderr = writer, &stderr
	runErr := command.Run()
	if err := writer.Close(); err != nil {
		t.Errorf("Close(stdout writer) error = %v, want nil", err)
	}
	if command.Process == nil {
		t.Fatalf("Run(server with stdout without a reader) error = %v, want a started process", runErr)
	}

	ipcPath := ipc.ServerQueuePrefix + strconv.Itoa(command.Process.Pid)
	queuePath := filepath.Join("/dev/mqueue", ipcPath[1:])
	t.Cleanup(func() {
		if err := os.Remove(queuePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Errorf("Remove(%q) after startup test error = %v, want nil or %v", queuePath, err, os.ErrNotExist)
		}
	})
	var exitErr *exec.ExitError
	if !errors.As(runErr, &exitErr) || exitErr.ExitCode() != exitcode.General {
		t.Errorf("Run(server with stdout without a reader) error = %v, stderr = %q, want exit %d", runErr, stderr.String(), exitcode.General)
	}
	if stderr.Len() == 0 {
		t.Error("Run(server with stdout without a reader) stderr is empty, want a startup diagnostic")
	}
	if _, err := os.Stat(queuePath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat(%q) after startup failure error = %v, want %v", queuePath, err, os.ErrNotExist)
	}
}
