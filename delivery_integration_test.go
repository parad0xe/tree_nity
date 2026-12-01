package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"tree_nity/src/ipc/protocol"
)

const integrationTimeout = 30 * time.Second

type integrationProcess struct {
	command *exec.Cmd
	stdout  *os.File
	reader  *bufio.Reader
	stderr  *os.File
}

// buildIntegrationBinary builds a race-instrumented binary in the test directory.
func buildIntegrationBinary(t *testing.T, name string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	path := filepath.Join(t.TempDir(), name)
	command := exec.CommandContext(ctx, "go", "build", "-race", "-o", path, "./src/"+name)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("go build -race ./src/%s error = %v, output = %q, want nil", name, err, output)
	}
	return path
}

// startIntegrationProcess captures output and stops the process when the test ends.
func startIntegrationProcess(t *testing.T, ctx context.Context, binary string, args ...string) *integrationProcess {
	t.Helper()
	stdout, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe(%q) error = %v, want nil", binary, err)
	}
	t.Cleanup(func() {
		if err := stdout.Close(); err != nil {
			t.Errorf("Close(stdout, %q) error = %v, want nil", binary, err)
		}
	})
	stderr, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		_ = writer.Close()
		t.Fatalf("CreateTemp(stderr, %q) error = %v, want nil", binary, err)
	}
	t.Cleanup(func() {
		if err := stderr.Close(); err != nil {
			t.Errorf("Close(stderr, %q) error = %v, want nil", binary, err)
		}
	})
	command := exec.CommandContext(ctx, binary, args...)
	command.Stdout, command.Stderr = writer, stderr
	startErr := command.Start()
	closeErr := writer.Close()
	if startErr != nil {
		t.Fatalf("Start(%q, %q) error = %v, want nil", binary, args, startErr)
	}
	p := &integrationProcess{command: command, stdout: stdout, reader: bufio.NewReader(stdout), stderr: stderr}
	t.Cleanup(func() {
		if command.ProcessState == nil {
			if err := command.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Errorf("Signal(SIGTERM, %q) error = %v, want nil", command.Args, err)
			}
			waitIntegrationProcess(t, p)
		}
		name := "/operator.client." + strconv.Itoa(command.Process.Pid)
		if filepath.Base(binary) == "server" {
			name = "/operator.server." + strconv.Itoa(command.Process.Pid)
		}
		if _, err := os.Stat(filepath.Join("/dev/mqueue", name[1:])); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("Stat(%q) after process exit error = %v, want %v", name, err, os.ErrNotExist)
		}
	})
	if closeErr != nil {
		t.Fatalf("Close(stdout writer, %q) error = %v, want nil", binary, closeErr)
	}
	return p
}

// waitIntegrationProcess checks the exit status and diagnostics after termination.
func waitIntegrationProcess(t *testing.T, p *integrationProcess) {
	t.Helper()
	err := p.command.Wait()
	stderr, readErr := os.ReadFile(p.stderr.Name())
	if err != nil || readErr != nil || len(stderr) != 0 {
		t.Errorf("Wait(%q) error = %v, stderr = %q, read error = %v, want exit 0 and empty stderr", p.command.Args, err, stderr, readErr)
	}
}

// integrationLine reads a complete output line within the test deadline.
func integrationLine(t *testing.T, p *integrationProcess) string {
	t.Helper()
	if err := p.stdout.SetReadDeadline(time.Now().Add(integrationTimeout)); err != nil {
		t.Fatalf("SetReadDeadline(%q) error = %v, want nil", p.command.Args, err)
	}
	line, err := p.reader.ReadString('\n')
	if err != nil {
		t.Fatalf("ReadString(%q) = %q, %v, want a complete line", p.command.Args, line, err)
	}
	return strings.TrimSuffix(line, "\n")
}

// integrationClient runs a command and returns its standard output.
func integrationClient(t *testing.T, ctx context.Context, binary, input string, args ...string) string {
	t.Helper()
	command := exec.CommandContext(ctx, binary, args...)
	command.Stdin = strings.NewReader(input)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	stdout, err := command.Output()
	if err != nil || stderr.Len() != 0 {
		t.Fatalf("client %q error = %v, stdout = %q, stderr = %q, want exit 0 and empty stderr", args, err, stdout, stderr.String())
	}
	return string(stdout)
}

// TestDeliveryToConsumerPrefixes checks independent ordered delivery through the binaries.
func TestDeliveryToConsumerPrefixes(t *testing.T) {
	server := buildIntegrationBinary(t, "server")
	client := buildIntegrationBinary(t, "client")
	type consumer struct {
		id      string
		prefix  string
		offsets []uint32
	}
	differentPrefixes := []consumer{
		{id: "all", offsets: []uint32{0, 1, 2, 3, 4}},
		{id: "user", prefix: "user", offsets: []uint32{0, 1, 2}},
		{id: "login", prefix: "user.login", offsets: []uint32{1}},
		{id: "admin", prefix: "admin", offsets: []uint32{3}},
	}
	samePrefix := []consumer{
		{id: "first", prefix: "user", offsets: []uint32{0, 1, 2}},
		{id: "second", prefix: "user", offsets: []uint32{0, 1, 2}},
	}
	messages := []struct{ key, value string }{
		{key: "user", value: "message-0"},
		{key: "user.login", value: "message-1"},
		{key: "user.logout", value: "message-2"},
		{key: "admin", value: "message-3"},
		{key: "other", value: "message-4"},
	}
	var input strings.Builder
	for _, message := range messages {
		input.WriteString(message.key + ":" + message.value + "\n")
	}
	tests := []struct {
		name      string
		stored    bool
		consumers []consumer
	}{
		{name: "different prefixes, new messages", consumers: differentPrefixes},
		{name: "different prefixes, stored messages", stored: true, consumers: differentPrefixes},
		{name: "same prefix, new messages", consumers: samePrefix},
		{name: "same prefix, stored messages", stored: true, consumers: samePrefix},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
			t.Cleanup(cancel)
			operator := startIntegrationProcess(t, ctx, server)
			ipcPath := integrationLine(t, operator)
			if got := integrationClient(t, ctx, client, "", ipcPath, "create", "events"); got != "topic created\n" {
				t.Errorf("create events stdout = %q, want %q", got, "topic created\n")
			}
			produce := func() {
				if got := integrationClient(t, ctx, client, input.String(), ipcPath, "produce", "events"); got != "" {
					t.Errorf("produce events stdout = %q, want empty", got)
				}
			}
			if tt.stored {
				produce()
			}
			subscribers := make([]*integrationProcess, len(tt.consumers))
			for i, c := range tt.consumers {
				subscribers[i] = startIntegrationProcess(t, ctx, client, ipcPath, "subscribe", "events", c.id, "--prefix", c.prefix, "--raw")
				if got := integrationLine(t, subscribers[i]); got != "subscribed to events" {
					t.Errorf("subscribe(%s, prefix %q) stdout = %q, want %q", c.id, c.prefix, got, "subscribed to events")
				}
			}
			if !tt.stored {
				produce()
			}
			for i, c := range tt.consumers {
				p := subscribers[i]
				for _, wantOffset := range c.offsets {
					var offset uint32
					if err := binary.Read(p.reader, binary.LittleEndian, &offset); err != nil {
						t.Fatalf("Read(offset, %s) error = %v, want offset %d", c.id, err, wantOffset)
					}
					fields := make([]string, 2)
					for j := range fields {
						var size uint32
						if err := binary.Read(p.reader, binary.LittleEndian, &size); err != nil {
							t.Fatalf("Read(field %d size, %s) error = %v, want nil", j, c.id, err)
						}
						if size > protocol.MessageSize {
							t.Fatalf("Read(field %d size, %s) = %d, want at most %d", j, c.id, size, protocol.MessageSize)
						}
						field := make([]byte, size)
						if _, err := io.ReadFull(p.reader, field); err != nil {
							t.Fatalf("ReadFull(field %d, %s) error = %v, want %d bytes", j, c.id, err, size)
						}
						fields[j] = string(field)
					}
					want := messages[wantOffset]
					if offset != wantOffset || fields[0] != want.key || fields[1] != want.value {
						t.Errorf("delivery(%s, prefix %q) = %d, %q, %q, want %d, %q, %q", c.id, c.prefix, offset, fields[0], fields[1], wantOffset, want.key, want.value)
					}
				}
			}
			if err := operator.command.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("Signal(SIGTERM, server) error = %v, want nil", err)
			}
			waitIntegrationProcess(t, operator)
			for _, p := range subscribers {
				waitIntegrationProcess(t, p)
			}
			for _, p := range append(subscribers, operator) {
				if output, err := io.ReadAll(p.reader); err != nil || len(output) != 0 {
					t.Errorf("remaining stdout(%q) = %q, %v, want no additional output", p.command.Args, output, err)
				}
			}
		})
	}
}
