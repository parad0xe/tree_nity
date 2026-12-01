package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"tree_nity/src/exitcode"
	"tree_nity/src/ipc"
	"tree_nity/src/ipc/id"
	"tree_nity/src/ipc/mqueue"
	"tree_nity/src/ipc/protocol"
	"tree_nity/src/lifecycle"
	"tree_nity/src/server/response"
	"tree_nity/src/server/session/consumer"
	"tree_nity/src/server/session/topic"
)

const (
	// testTimeout is the longest a test waits for an event before it fails.
	testTimeout = 5 * time.Second
	// validFrame decodes to a heartbeat for an unknown consumer.
	validFrame = `{"opcode":8,"emitter":0,"metadata":{"clientIPC":"` + ipc.ClientQueuePrefix + `1"},"payload":{"clientId":"client-1"}}`
	// invalidFrame does not decode to protocol data.
	invalidFrame = "not json"
)

// call is a function running in its own goroutine. Its context is cancelled,
// and the goroutine waited for, when the test ends.
type call struct {
	name     string
	cancel   context.CancelFunc
	done     chan lifecycle.ExitResult
	result   lifecycle.ExitResult
	returned bool
}

// startCall runs f in its own goroutine, with a context derived from parent.
func startCall(t *testing.T, parent context.Context, name string, f func(context.Context) (int, error)) *call {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	c := &call{
		name:   name,
		cancel: cancel,
		done:   make(chan lifecycle.ExitResult, 1),
	}
	go func() {
		code, err := f(ctx)
		c.done <- lifecycle.NewExitResult(code, err)
	}()
	t.Cleanup(func() {
		c.cancel()
		c.wait(t)
	})
	return c
}

// wait returns the result of the call. It fails the test when the call does
// not return within testTimeout.
func (c *call) wait(t *testing.T) lifecycle.ExitResult {
	t.Helper()
	if !c.returned {
		select {
		case c.result = <-c.done:
			c.returned = true
		case <-time.After(testTimeout):
			t.Fatalf("%s did not return within %v", c.name, testTimeout)
		}
	}
	return c.result
}

// pipeReader reads what is written to a pipe, line by line.
type pipeReader struct {
	pipe   *os.File
	reader *bufio.Reader
}

// newPipeReader returns a pipeReader that reads from r.
func newPipeReader(r *os.File) *pipeReader {
	return &pipeReader{
		pipe:   r,
		reader: bufio.NewReader(r),
	}
}

// waitFor reads lines until one contains want. It fails the test when no such
// line arrives within testTimeout.
func (p *pipeReader) waitFor(t *testing.T, want string) {
	t.Helper()
	if err := p.pipe.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatalf("SetReadDeadline() error = %v, want nil", err)
	}
	for {
		line, err := p.reader.ReadString('\n')
		if strings.Contains(line, want) {
			return
		}
		if err != nil {
			t.Fatalf("ReadString() error = %v, want a line containing %q within %v", err, want, testTimeout)
		}
	}
}

// captureStderr sends os.Stderr to a pipe until the test ends, so that the test
// can read what the code under test writes to it.
func captureStderr(t *testing.T) *pipeReader {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe() error = %v, want nil", err)
	}
	stderr := os.Stderr
	os.Stderr = w
	t.Cleanup(func() {
		os.Stderr = stderr
		if err := w.Close(); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
		if err := r.Close(); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
	})
	return newPipeReader(r)
}

// serverIPCPath returns the inbound queue name of the server running as pid.
func serverIPCPath(pid int) string {
	return fmt.Sprintf("/operator.server.%d", pid)
}

// newTestApplication creates the server application, and drops it when the
// test ends.
func newTestApplication(t *testing.T) *application {
	t.Helper()
	app, err := newApplication()
	if err != nil {
		t.Fatalf("newApplication() error = %v, want nil", err)
	}
	t.Cleanup(func() {
		if err := app.drop(); err != nil {
			t.Errorf("drop() error = %v, want nil", err)
		}
	})
	return app
}

// tryNewApplication creates the server application, drops it when the test
// ends if it was created, and returns the creation error.
func tryNewApplication(t *testing.T) error {
	t.Helper()
	app, err := newApplication()
	if err == nil {
		t.Cleanup(func() {
			if err := app.drop(); err != nil {
				t.Errorf("drop() error = %v, want nil", err)
			}
		})
	}
	return err
}

// newBrokenApplication returns an application whose inbound queue is already
// closed and removed, so that receiving from it fails with EBADF.
func newBrokenApplication(t *testing.T) *application {
	t.Helper()
	app, err := newApplication()
	if err != nil {
		t.Fatalf("newApplication() error = %v, want nil", err)
	}
	if err := app.inbound.Drop(); err != nil {
		t.Fatalf("Drop() error = %v, want nil", err)
	}
	return app
}

// tryConnect opens and closes a sender on the queue ipcPath, and returns the
// open error.
func tryConnect(t *testing.T, ipcPath string) error {
	t.Helper()
	s, err := mqueue.NewSender(ipcPath)
	if err == nil {
		if err := s.Close(); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
	}
	return err
}

// send sends frame to the queue ipcPath.
func send(t *testing.T, ipcPath string, frame string) {
	t.Helper()
	s, err := mqueue.NewSender(ipcPath)
	if err != nil {
		t.Fatalf("NewSender(%q) error = %v, want nil", ipcPath, err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
	}()
	if err := s.Send([]byte(frame)); err != nil {
		t.Fatalf("Send(%q) error = %v, want nil", frame, err)
	}
}

// cancelledContext returns a context that is already done.
func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// requestedShutdown returns a shutdown that is already requested.
func requestedShutdown() lifecycle.GracefulShutdown {
	requestedChan := make(chan struct{})
	close(requestedChan)
	return lifecycle.NewGracefulShutdown(requestedChan)
}

func TestNewApplicationCreatesQueue(t *testing.T) {
	app := newTestApplication(t)

	want := serverIPCPath(os.Getpid())
	if got := app.inbound.IPCPath(); got != want {
		t.Errorf("newApplication() IPCPath() = %q, want %q", got, want)
	}
	if err := tryConnect(t, want); err != nil {
		t.Errorf("NewSender(%q) error = %v, want nil", want, err)
	}
}

// TestNewApplicationInitializesTopicManager checks that topic state is ready before listening.
func TestNewApplicationInitializesTopicManager(t *testing.T) {
	app := newTestApplication(t)
	if app.topicManager == nil {
		t.Error("newApplication() topic manager = nil, want an initialized manager")
	}
}

func TestNewApplicationRejectsExistingQueue(t *testing.T) {
	newTestApplication(t)

	if err := tryNewApplication(t); !errors.Is(err, os.ErrExist) {
		t.Errorf("newApplication() with an existing queue error = %v, want %v", err, os.ErrExist)
	}
}

func TestDropWithoutInbound(t *testing.T) {
	var app application

	if err := app.drop(); err != nil {
		t.Errorf("drop() without an inbound error = %v, want nil", err)
	}
}

func TestDropRemovesQueue(t *testing.T) {
	app, err := newApplication()
	if err != nil {
		t.Fatalf("newApplication() error = %v, want nil", err)
	}
	ipcPath := app.inbound.IPCPath()

	if err := app.drop(); err != nil {
		t.Fatalf("drop() error = %v, want nil", err)
	}

	if err := tryConnect(t, ipcPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("NewSender(%q) after drop() error = %v, want %v", ipcPath, err, os.ErrNotExist)
	}
}

func TestListenStopsWhenReady(t *testing.T) {
	app := newTestApplication(t)
	c := startCall(t, context.Background(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, requestedShutdown())
	})

	res := c.wait(t)
	if res.Code() != exitcode.Success {
		t.Errorf("listen() after a shutdown request code = %d, want %d", res.Code(), exitcode.Success)
	}
	if res.Err() != nil {
		t.Errorf("listen() after a shutdown request error = %v, want nil", res.Err())
	}
}

func TestListenStopsWhenCancelled(t *testing.T) {
	app := newTestApplication(t)
	c := startCall(t, context.Background(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})

	c.cancel()

	res := c.wait(t)
	if res.Code() != exitcode.Success {
		t.Errorf("listen() with a cancelled context code = %d, want %d", res.Code(), exitcode.Success)
	}
	if !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() with a cancelled context error = %v, want %v", res.Err(), context.Canceled)
	}
}

func TestListenSkipsInvalidFrame(t *testing.T) {
	app := newTestApplication(t)
	stderr := captureStderr(t)
	requestedChan := make(chan struct{})
	c := startCall(t, context.Background(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.NewGracefulShutdown(requestedChan))
	})

	send(t, app.inbound.IPCPath(), invalidFrame)
	stderr.waitFor(t, ipc.ErrInvalidFrame.Error())
	close(requestedChan)

	res := c.wait(t)
	if res.Code() != exitcode.Success {
		t.Errorf("listen() after an invalid frame then a shutdown request code = %d, want %d", res.Code(), exitcode.Success)
	}
	if res.Err() != nil {
		t.Errorf("listen() after an invalid frame then a shutdown request error = %v, want nil", res.Err())
	}
}

// TestListenRejectsInvalidTopic checks immediate replies before payload dispatch.
func TestListenRejectsInvalidTopic(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload string
	}{
		{name: "create", opcode: protocol.CreateTopic, payload: `{"topic":"bad/topic"}`},
		{name: "check", opcode: protocol.CheckTopic, payload: `{"topic":"bad/topic"}`},
		{name: "produce", opcode: protocol.ProduceMessage, payload: `{"topic":"bad/topic","message":{"key":"","value":""}}`},
		{name: "subscribe", opcode: protocol.TopicSubscription, payload: `{"clientId":"subscriber","topic":"bad/topic","prefix":""}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := newTestApplication(t)
			inbound := newServerClientInbox(t)
			stderr := captureStderr(t)
			c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
				return app.listen(ctx, lifecycle.GracefulShutdown{})
			})
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":{"clientIPC":%q},"payload":%s}`, tt.opcode, protocol.Client, inbound.IPCPath(), tt.payload)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			send(t, app.inbound.IPCPath(), frame)
			data, err := inbound.Recv(ctx)
			if err != nil {
				t.Fatalf("Recv(%s invalid topic reply) within 1s error = %v, want nil", tt.name, err)
			}
			if data.Emitter() != protocol.Server || data.Opcode() != protocol.ErrorReply {
				t.Errorf("invalid %s reply envelope = %v/%v, want %v/%v", tt.name, data.Emitter(), data.Opcode(), protocol.Server, protocol.ErrorReply)
			}
			if payload, ok := data.Payload().(*protocol.ErrorReplyPayload); !ok {
				t.Errorf("invalid %s reply payload = %T, want *protocol.ErrorReplyPayload", tt.name, data.Payload())
			} else if payload.Kind() != protocol.InvalidRequest || payload.Reason() == "" {
				t.Errorf("invalid %s rejection = %v, %q, want %v and a nonempty reason", tt.name, payload.Kind(), payload.Reason(), protocol.InvalidRequest)
			}
			stderr.waitFor(t, ipc.ErrInvalidFrame.Error())
			sendCreateRequest(t, app, inbound.IPCPath(), "events")
			receiveServerReply(t, inbound, protocol.CreateTopicReply)
			c.cancel()
			if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
				t.Errorf("listen() after invalid %s and cancellation = %d, %v, want %d and %v", tt.name, res.Code(), res.Err(), exitcode.Success, context.Canceled)
			}
		})
	}
}

// TestListenSkipsUnreadableReplyMetadata checks that invalid frames cannot reuse another endpoint.
func TestListenSkipsUnreadableReplyMetadata(t *testing.T) {
	tests := []struct {
		name       string
		metadata   string
		brokenJSON bool
	}{
		{name: "unreadable JSON", brokenJSON: true},
		{name: "null metadata", metadata: `null`},
		{name: "missing IPC", metadata: `{}`},
		{name: "null IPC", metadata: `{"clientIPC":null}`},
		{name: "empty IPC", metadata: `{"clientIPC":""}`},
		{name: "invalid IPC type", metadata: `{"clientIPC":42}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := newTestApplication(t)
			inbound := newServerClientInbox(t)
			stderr := captureStderr(t)
			c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
				return app.listen(ctx, lifecycle.GracefulShutdown{})
			})
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":%s,"payload":{"topic":"bad/topic"}}`, protocol.CreateTopic, protocol.Client, tt.metadata)
			if tt.brokenJSON {
				frame = fmt.Sprintf(`{"metadata":{"clientIPC":%q},"payload":`, inbound.IPCPath())
			}
			send(t, app.inbound.IPCPath(), frame)
			stderr.waitFor(t, ipc.ErrInvalidFrame.Error())
			sendCreateRequest(t, app, inbound.IPCPath(), "events")
			receiveServerReply(t, inbound, protocol.CreateTopicReply)
			c.cancel()
			if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
				t.Errorf("listen() after %s and cancellation = %d, %v, want %d and %v", tt.name, res.Code(), res.Err(), exitcode.Success, context.Canceled)
			}
		})
	}
}

// TestListenSkipsUnusableReplyRouting checks metadata replacement and client emitters.
func TestListenSkipsUnusableReplyRouting(t *testing.T) {
	tests := []struct {
		name   string
		fields string
	}{
		{name: "metadata replaced by empty object", fields: `"emitter":0,"metadata":{"clientIPC":%q},"metadata":{}`},
		{name: "metadata replaced by null", fields: `"emitter":0,"metadata":{"clientIPC":%q},"metadata":null`},
		{name: "metadata replaced by array", fields: `"emitter":0,"metadata":{"clientIPC":%q},"metadata":[]`},
		{name: "server emitter", fields: `"emitter":1,"metadata":{"clientIPC":%q}`},
		{name: "unknown emitter", fields: `"emitter":2,"metadata":{"clientIPC":%q}`},
		{name: "missing emitter", fields: `"metadata":{"clientIPC":%q}`},
		{name: "null emitter", fields: `"emitter":null,"metadata":{"clientIPC":%q}`},
		{name: "invalid emitter type", fields: `"emitter":"client","metadata":{"clientIPC":%q}`},
		{name: "client replaced by server", fields: `"emitter":0,"emitter":1,"metadata":{"clientIPC":%q}`},
		{name: "client replaced by null", fields: `"emitter":0,"emitter":null,"metadata":{"clientIPC":%q}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := newTestApplication(t)
			inbound := newServerClientInbox(t)
			stderr := captureStderr(t)
			c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
				return app.listen(ctx, lifecycle.GracefulShutdown{})
			})
			fields := fmt.Sprintf(tt.fields, inbound.IPCPath())
			frame := fmt.Sprintf(`{"opcode":%d,%s,"payload":{"topic":"bad/topic"}}`, protocol.CreateTopic, fields)
			send(t, app.inbound.IPCPath(), frame)
			stderr.waitFor(t, ipc.ErrInvalidFrame.Error())
			sendCreateRequest(t, app, inbound.IPCPath(), "events")
			receiveServerReply(t, inbound, protocol.CreateTopicReply)
			c.cancel()
			if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
				t.Errorf("listen() after %s and cancellation = %d, %v, want %d and %v", tt.name, res.Code(), res.Err(), exitcode.Success, context.Canceled)
			}
		})
	}
}

// TestListenInvalidRequestDoesNotBlockOnFullQueue checks one-attempt rejection delivery.
func TestListenInvalidRequestDoesNotBlockOnFullQueue(t *testing.T) {
	app := newTestApplication(t)
	slow := newServerClientInbox(t)
	fast, err := ipc.NewInbound(slow.IPCPath()+".fast", protocol.Decode)
	if err != nil {
		t.Fatalf("NewInbound(fast client) error = %v, want nil", err)
	}
	t.Cleanup(func() {
		if err := fast.Drop(); err != nil {
			t.Errorf("Drop(fast client) error = %v, want nil", err)
		}
	})
	count := fillServerClientInbox(t, slow)
	stderr := captureStderr(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":{"clientIPC":%q},"payload":{"topic":"bad/topic"}}`, protocol.CreateTopic, protocol.Client, slow.IPCPath())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	send(t, app.inbound.IPCPath(), frame)
	sendCreateRequest(t, app, fast.IPCPath(), "events")
	data, err := fast.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv(fast client) after invalid request to a full queue within 1s error = %v, want nil", err)
	}
	if data.Emitter() != protocol.Server || data.Opcode() != protocol.CreateTopicReply {
		t.Errorf("fast client reply = %v/%v, want %v/%v", data.Emitter(), data.Opcode(), protocol.Server, protocol.CreateTopicReply)
	}
	stderr.waitFor(t, ipc.ErrInvalidFrame.Error())
	for range count {
		receiveServerReply(t, slow, protocol.ServerShutdown)
	}
	sendCheckRequest(t, app, slow.IPCPath(), "events")
	receiveServerReply(t, slow, protocol.CheckTopicReply)
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after a full rejection queue = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenContinuesAfterInvalidRequestReplyFailure checks recoverable rejection errors.
func TestListenContinuesAfterInvalidRequestReplyFailure(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	stderr := captureStderr(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":{"clientIPC":%q},"payload":{"topic":"bad/topic"}}`, protocol.CreateTopic, protocol.Client, ipc.ClientQueuePrefix+"invalid/queue")
	send(t, app.inbound.IPCPath(), frame)
	stderr.waitFor(t, mqueue.ErrInvalidName.Error())
	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after invalid reply queue = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenRejectsUnknownSubscriber checks rejection delivery before graceful shutdown.
func TestListenRejectsUnknownSubscriber(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	requestedChan := make(chan struct{})
	c := startCall(t, context.Background(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.NewGracefulShutdown(requestedChan))
	})

	data, err := protocol.NewData(protocol.ConsumerInfo, protocol.NewClientMetadata(inbound.IPCPath()), protocol.NewConsumerInfoPayload("consumer-1"))
	if err != nil {
		t.Fatalf("NewData(ConsumerInfo, %q) error = %v, want nil", inbound.IPCPath(), err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(ConsumerInfo) error = %v, want nil", err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
	data = receiveServerReply(t, inbound, protocol.ErrorReply)
	reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
	if !ok {
		t.Errorf("ConsumerInfo rejection payload = %T, want *protocol.ErrorReplyPayload", data.Payload())
	} else if reply.Kind() != protocol.ClientNotFound || reply.Reason() == "" {
		t.Errorf("ConsumerInfo rejection = %v, %q, want %v and a nonempty reason", reply.Kind(), reply.Reason(), protocol.ClientNotFound)
	}
	close(requestedChan)

	res := c.wait(t)
	if res.Code() != exitcode.Success {
		t.Errorf("listen() after an unknown subscriber then a shutdown request code = %d, want %d", res.Code(), exitcode.Success)
	}
	if res.Err() != nil {
		t.Errorf("listen() after an unknown subscriber then a shutdown request error = %v, want nil", res.Err())
	}
}

func TestListenReportsReceiveFailure(t *testing.T) {
	app := newBrokenApplication(t)
	c := startCall(t, context.Background(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})

	res := c.wait(t)
	if res.Code() != exitcode.IPC {
		t.Errorf("listen() on a closed queue code = %d, want %d", res.Code(), exitcode.IPC)
	}
	if !errors.Is(res.Err(), syscall.EBADF) {
		t.Errorf("listen() on a closed queue error = %v, want %v", res.Err(), syscall.EBADF)
	}
}

func TestRunReturnsWhenAlreadyCancelled(t *testing.T) {
	app := newTestApplication(t)
	c := startCall(t, cancelledContext(), "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.GracefulShutdown{})
	})

	res := c.wait(t)
	if res.Code() != exitcode.Success {
		t.Errorf("run() with a done context code = %d, want %d", res.Code(), exitcode.Success)
	}
	if !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("run() with a done context error = %v, want %v", res.Err(), context.Canceled)
	}
}

// TestRunReturnsWhenShutdownAlreadyRequested checks shutdown independently of cancellation.
func TestRunReturnsWhenShutdownAlreadyRequested(t *testing.T) {
	app := newTestApplication(t)
	c := startCall(t, t.Context(), "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, requestedShutdown())
	})

	res := c.wait(t)
	if res.Code() != exitcode.Success || res.Err() != nil {
		t.Errorf("run() with shutdown already requested = %d, %v, want %d and nil", res.Code(), res.Err(), exitcode.Success)
	}
}

func TestRunStopsAfterSignal(t *testing.T) {
	app := newTestApplication(t)
	stderr := captureStderr(t)
	requestedChan := make(chan struct{})
	c := startCall(t, t.Context(), "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.NewGracefulShutdown(requestedChan))
	})

	// The frame shows that listen is running before the signal arrives.
	send(t, app.inbound.IPCPath(), validFrame)
	stderr.waitFor(t, consumer.ErrNotFound.Error())
	// Requesting shutdown plays the role of SIGINT without canceling run's context.
	close(requestedChan)

	res := c.wait(t)
	if res.Code() != exitcode.Success {
		t.Errorf("run() after a signal code = %d, want %d", res.Code(), exitcode.Success)
	}
	if res.Err() != nil {
		t.Errorf("run() after a signal error = %v, want nil", res.Err())
	}
}

// TestRunStopsWhenCancelled checks interruption without a graceful shutdown request.
func TestRunStopsWhenCancelled(t *testing.T) {
	app := newTestApplication(t)
	stderr := captureStderr(t)
	c := startCall(t, t.Context(), "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.GracefulShutdown{})
	})

	send(t, app.inbound.IPCPath(), validFrame)
	stderr.waitFor(t, consumer.ErrNotFound.Error())
	c.cancel()

	res := c.wait(t)
	if res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("run() with a canceled context and no shutdown request = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestRunRejectsUnadmittedRequestAfterShutdown checks rejection while IPC remains active.
func TestRunRejectsUnadmittedRequestAfterShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	received := make(chan struct{})
	resume := make(chan struct{})
	ipcPath := serverIPCPath(os.Getpid())
	inbound, err := ipc.NewInbound(ipcPath, func(frame []byte) (protocol.Data, error) {
		data, err := protocol.Decode(frame)
		if err != nil {
			return data, err
		}
		close(received)
		select {
		case <-resume:
			return data, nil
		case <-ctx.Done():
			return protocol.Data{}, ctx.Err()
		}
	})
	if err != nil {
		t.Fatalf("NewInbound(%q) during setup error = %v, want nil", ipcPath, err)
	}
	app := &application{inbound: inbound, topicManager: topic.NewManager()}
	t.Cleanup(func() {
		if err := app.drop(); err != nil {
			t.Errorf("drop() after a request and shutdown error = %v, want nil", err)
		}
	})
	client := newServerClientInbox(t)
	requestedChan := make(chan struct{})
	c := startCall(t, ctx, "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.NewGracefulShutdown(requestedChan))
	})

	sendCreateRequest(t, app, client.IPCPath(), "events")
	select {
	case <-received:
	case <-ctx.Done():
		t.Fatalf("run() did not receive CreateTopic(events) before shutdown: error = %v, want a received request", ctx.Err())
	}
	close(requestedChan)
	close(resume)

	data := receiveServerReply(t, client, protocol.ServerShutdown)
	if _, ok := data.Payload().(*protocol.ServerShutdownPayload); !ok {
		t.Errorf("CreateTopic(events) after shutdown reply payload = %T, want *protocol.ServerShutdownPayload", data.Payload())
	}
	res := c.wait(t)
	if res.Code() != exitcode.Success || res.Err() != nil {
		t.Errorf("run() after receiving CreateTopic(events) then shutdown = %d, %v, want %d and nil", res.Code(), res.Err(), exitcode.Success)
	}
	if err := app.topicManager.ListTopics(ctx, *protocol.NewClientMetadata(client.IPCPath()), *protocol.NewListTopicPayload()); err != nil {
		t.Errorf("ListTopics() after rejected creation error = %v, want nil", err)
		return
	}
	data = receiveServerReply(t, client, protocol.ListTopicReply)
	if payload, ok := data.Payload().(*protocol.ListTopicReplyPayload); !ok {
		t.Errorf("ListTopics() after rejected creation payload = %T, want *protocol.ListTopicReplyPayload", data.Payload())
	} else if topics := payload.Topics(); len(topics) != 0 {
		t.Errorf("ListTopics() after rejected creation = %v, want no topics", topics)
	}
}

func TestRunReportsReceiveFailure(t *testing.T) {
	app := newBrokenApplication(t)
	c := startCall(t, context.Background(), "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.GracefulShutdown{})
	})

	res := c.wait(t)
	if res.Code() != exitcode.IPC {
		t.Errorf("run() on a closed queue code = %d, want %d", res.Code(), exitcode.IPC)
	}
	if !errors.Is(res.Err(), syscall.EBADF) {
		t.Errorf("run() on a closed queue error = %v, want %v", res.Err(), syscall.EBADF)
	}
}

// newServerClientInbox creates a reply queue and removes it after the test.
func newServerClientInbox(t *testing.T) *ipc.Inbound {
	t.Helper()
	ipcPath := fmt.Sprintf("%sserver-test.%d.%s", ipc.ClientQueuePrefix, os.Getpid(), strings.ReplaceAll(t.Name(), "/", "."))
	inbound, err := ipc.NewInbound(ipcPath, protocol.Decode)
	if err != nil {
		t.Fatalf("NewInbound(%q) error = %v, want nil", ipcPath, err)
	}
	t.Cleanup(func() {
		if err := inbound.Drop(); err != nil {
			t.Errorf("Drop(%q) error = %v, want nil", ipcPath, err)
		}
	})
	return inbound
}

// sendCreateRequest sends a topic creation request through the server queue.
func sendCreateRequest(t *testing.T, app *application, clientIPC, topicID string) {
	t.Helper()
	data, err := protocol.NewData(protocol.CreateTopic, protocol.NewClientMetadata(clientIPC), protocol.NewCreateTopicPayload(topicID))
	if err != nil {
		t.Fatalf("NewData(CreateTopic, %q, %q) error = %v, want nil", clientIPC, topicID, err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(CreateTopic, %q, %q) error = %v, want nil", clientIPC, topicID, err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
}

// sendCheckRequest sends a topic check through the server queue.
func sendCheckRequest(t *testing.T, app *application, clientIPC, topicID string) {
	t.Helper()
	data, err := protocol.NewData(protocol.CheckTopic, protocol.NewClientMetadata(clientIPC), protocol.NewCheckTopicPayload(topicID))
	if err != nil {
		t.Fatalf("NewData(CheckTopic, %q, %q) error = %v, want nil", clientIPC, topicID, err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(CheckTopic, %q, %q) error = %v, want nil", clientIPC, topicID, err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
}

// receiveServerReply checks the opcode and emitter of a response from the running server.
func receiveServerReply(t *testing.T, inbound *ipc.Inbound, opcode protocol.Opcode) protocol.Data {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	data, err := inbound.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv(%q) error = %v, want nil", inbound.IPCPath(), err)
	}
	if data.Emitter() != protocol.Server || data.Opcode() != opcode {
		t.Errorf("Recv(%q) emitter = %v, opcode = %v, want %v and %v", inbound.IPCPath(), data.Emitter(), data.Opcode(), protocol.Server, opcode)
	}
	return data
}

// TestDispatchListsTopics checks the names returned for empty and populated registries.
func TestDispatchListsTopics(t *testing.T) {
	tests := []struct {
		name  string
		count int
	}{
		{name: "empty"},
		{name: "single topic", count: 1},
		{name: "many topics", count: 128},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
			defer cancel()
			app := &application{topicManager: topic.NewManager()}
			inbound := newServerClientInbox(t)
			metadata := protocol.NewClientMetadata(inbound.IPCPath())
			want := make([]string, tt.count)
			for i := range want {
				want[i] = fmt.Sprintf("topic-%03d", i)
				data, err := protocol.NewData(protocol.CreateTopic, metadata, protocol.NewCreateTopicPayload(want[i]))
				if err != nil {
					t.Fatalf("NewData(CreateTopic, %q) during setup error = %v, want nil", want[i], err)
				}
				if code, err := app.dispatch(ctx, lifecycle.GracefulShutdown{}, data); code != exitcode.Success || err != nil {
					t.Fatalf("dispatch(CreateTopic, %q) during setup = %d, %v, want %d and nil", want[i], code, err, exitcode.Success)
				}
				receiveServerReply(t, inbound, protocol.CreateTopicReply)
			}
			data, err := protocol.NewData(protocol.ListTopic, metadata, protocol.NewListTopicPayload())
			if err != nil {
				t.Fatalf("NewData(ListTopic) during setup error = %v, want nil", err)
			}
			if code, err := app.dispatch(ctx, lifecycle.GracefulShutdown{}, data); code != exitcode.Success || err != nil {
				t.Errorf("dispatch(ListTopic) with %d topics = %d, %v, want %d and nil", tt.count, code, err, exitcode.Success)
				return
			}
			data = receiveServerReply(t, inbound, protocol.ListTopicReply)
			reply, ok := data.Payload().(*protocol.ListTopicReplyPayload)
			if !ok {
				t.Errorf("dispatch(ListTopic) with %d topics reply payload = %T, want *protocol.ListTopicReplyPayload", tt.count, data.Payload())
				return
			}
			got := reply.Topics()
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Errorf("dispatch(ListTopic) with topics %q = %q, want the same names in any order", want, got)
			}
		})
	}
}

// TestDispatchRejectsUnknownSubscriber checks the consumer lookup rejection.
func TestDispatchRejectsUnknownSubscriber(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload protocol.Payload
	}{
		{name: "consumer info", opcode: protocol.ConsumerInfo, payload: protocol.NewConsumerInfoPayload("consumer-1")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			inbound := newServerClientInbox(t)
			data, err := protocol.NewData(tt.opcode, protocol.NewClientMetadata(inbound.IPCPath()), tt.payload)
			if err != nil {
				t.Fatalf("NewData(%v, %q) during setup error = %v, want nil", tt.opcode, inbound.IPCPath(), err)
			}
			if code, err := app.dispatch(t.Context(), lifecycle.GracefulShutdown{}, data); code != exitcode.Success || err != nil {
				t.Errorf("dispatch(%v, %q, %T) = %d, %v, want %d and nil after rejection", tt.opcode, inbound.IPCPath(), tt.payload, code, err, exitcode.Success)
				return
			}
			data = receiveServerReply(t, inbound, protocol.ErrorReply)
			reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
			if !ok {
				t.Errorf("dispatch(%v) rejection payload = %T, want *protocol.ErrorReplyPayload", tt.opcode, data.Payload())
			} else if reply.Kind() != protocol.ClientNotFound || reply.Reason() == "" {
				t.Errorf("dispatch(%v) rejection = %v, %q, want %v and a nonempty reason", tt.opcode, reply.Kind(), reply.Reason(), protocol.ClientNotFound)
			}
		})
	}
}

// TestDispatchDoesNotReplyToNotifications checks one-way requests without timing assumptions.
func TestDispatchDoesNotReplyToNotifications(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload protocol.Payload
		wantErr error
	}{
		{name: "acknowledgement", opcode: protocol.Acknowledgement, payload: protocol.NewAcknowledgementPayload("client-1", 1), wantErr: consumer.ErrNotFound},
		{name: "heartbeat", opcode: protocol.ConsumerHeartbeat, payload: protocol.NewConsumerHeartbeatPayload("client-1"), wantErr: consumer.ErrNotFound},
		{name: "disconnect", opcode: protocol.ConsumerDisconnect, payload: protocol.NewConsumerDisconnectPayload("client-1"), wantErr: consumer.ErrNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			inbound := newServerClientInbox(t)
			metadata := *protocol.NewClientMetadata(inbound.IPCPath())
			data, err := protocol.NewData(tt.opcode, &metadata, tt.payload)
			if err != nil {
				t.Fatalf("NewData(%v, %q) during setup error = %v, want nil", tt.opcode, inbound.IPCPath(), err)
			}
			if code, err := app.dispatch(t.Context(), lifecycle.GracefulShutdown{}, data); code != exitcode.General || !errors.Is(err, tt.wantErr) {
				t.Errorf("dispatch(%v, %q) = %d, %v, want %d and %v", tt.opcode, inbound.IPCPath(), code, err, exitcode.General, tt.wantErr)
			}
			// A marker sent after dispatch must be the first frame in the client queue.
			if err := response.TrySendToClient(t.Context(), metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload()); err != nil {
				t.Fatalf("TrySendToClient(ServerShutdown) after dispatch(%v) error = %v, want nil", tt.opcode, err)
			}
			receiveServerReply(t, inbound, protocol.ServerShutdown)
		})
	}
}

// TestDispatchConsumerDisconnectReleasesName checks one-way dispatch during normal operation and shutdown.
func TestDispatchConsumerDisconnectReleasesName(t *testing.T) {
	tests := []struct {
		name     string
		shutdown bool
	}{
		{name: "normal operation"},
		{name: "shutdown requested", shutdown: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			inbound := newServerClientInbox(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			metadata := *protocol.NewClientMetadata(inbound.IPCPath())
			dispatch := func(shutdown lifecycle.GracefulShutdown, opcode protocol.Opcode, payload protocol.Payload) {
				t.Helper()
				data, err := protocol.NewData(opcode, &metadata, payload)
				if err != nil {
					t.Fatalf("NewData(%v) error = %v, want nil", opcode, err)
				}
				if code, err := app.dispatch(ctx, shutdown, data); code != exitcode.Success || err != nil {
					t.Fatalf("dispatch(%v) during %s = %d, %v, want %d and nil", opcode, tt.name, code, err, exitcode.Success)
				}
			}
			dispatch(lifecycle.GracefulShutdown{}, protocol.CreateTopic, protocol.NewCreateTopicPayload("events"))
			receiveServerReply(t, inbound, protocol.CreateTopicReply)
			subscription := protocol.NewTopicSubscriptionPayload("subscriber", "events", "", nil)
			dispatch(lifecycle.GracefulShutdown{}, protocol.TopicSubscription, subscription)
			receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
			var shutdown lifecycle.GracefulShutdown
			if tt.shutdown {
				shutdown = requestedShutdown()
			}
			dispatch(shutdown, protocol.ConsumerDisconnect, protocol.NewConsumerDisconnectPayload("subscriber"))
			if err := response.TrySendToClient(ctx, metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload()); err != nil {
				t.Fatalf("TrySendToClient(marker) after disconnect during %s error = %v, want nil", tt.name, err)
			}
			receiveServerReply(t, inbound, protocol.ServerShutdown)
			dispatch(lifecycle.GracefulShutdown{}, protocol.TopicSubscription, subscription)
			receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
		})
	}
}

// TestDispatchConsumerHeartbeatRoutesActiveConsumer checks the empty heartbeat response.
func TestDispatchConsumerHeartbeatRoutesActiveConsumer(t *testing.T) {
	app := &application{topicManager: topic.NewManager()}
	inbound := newServerClientInbox(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	dispatch := func(opcode protocol.Opcode, payload protocol.Payload) {
		t.Helper()
		data, err := protocol.NewData(opcode, &metadata, payload)
		if err != nil {
			t.Fatalf("NewData(%v) error = %v, want nil", opcode, err)
		}
		if code, err := app.dispatch(ctx, lifecycle.GracefulShutdown{}, data); code != exitcode.Success || err != nil {
			t.Fatalf("dispatch(%v) = %d, %v, want %d and nil", opcode, code, err, exitcode.Success)
		}
	}
	dispatch(protocol.CreateTopic, protocol.NewCreateTopicPayload("events"))
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	dispatch(protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload("subscriber", "events", "", nil))
	receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
	dispatch(protocol.ConsumerHeartbeat, protocol.NewConsumerHeartbeatPayload("subscriber"))
	receiveServerReply(t, inbound, protocol.ConsumerHeartbeatReply)
}

// TestDispatchRejectsServerFrames checks rejection of server opcodes overlapping client opcodes.
func TestDispatchRejectsServerFrames(t *testing.T) {
	app := &application{topicManager: topic.NewManager()}
	data, err := protocol.NewData(protocol.CreateTopicReply, protocol.NewServerMetadata(), protocol.NewCreateTopicReplyPayload())
	if err != nil {
		t.Fatalf("NewData(CreateTopicReply) during setup error = %v, want nil", err)
	}
	if code, err := app.dispatch(t.Context(), lifecycle.GracefulShutdown{}, data); code != exitcode.General || !errors.Is(err, errUnhandledOpcode) {
		t.Errorf("dispatch(CreateTopicReply) = %d, %v, want %d and %v", code, err, exitcode.General, errUnhandledOpcode)
	}
}

// TestDispatchPropagatesRejectionErrors checks failures opening the rejection reply queue.
func TestDispatchPropagatesRejectionErrors(t *testing.T) {
	tests := []struct {
		name    string
		ipcPath string
		wantErr error
	}{
		{name: "invalid name", ipcPath: ipc.ClientQueuePrefix + "invalid/queue", wantErr: mqueue.ErrInvalidName},
		{name: "missing queue", ipcPath: fmt.Sprintf("%sserver-test.missing.%d", ipc.ClientQueuePrefix, os.Getpid()), wantErr: os.ErrNotExist},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			data, err := protocol.NewData(protocol.ConsumerInfo, protocol.NewClientMetadata(tt.ipcPath), protocol.NewConsumerInfoPayload("consumer-1"))
			if err != nil {
				t.Fatalf("NewData(ConsumerInfo, %q) during setup error = %v, want nil", tt.ipcPath, err)
			}
			code, err := app.dispatch(t.Context(), lifecycle.GracefulShutdown{}, data)
			if code != exitcode.General || !errors.Is(err, tt.wantErr) || errors.Is(err, errUnhandledOpcode) {
				t.Errorf("dispatch(ConsumerInfo, %q) = %d, %v, want %d and %v from the handler", tt.ipcPath, code, err, exitcode.General, tt.wantErr)
			}
		})
	}
}

// TestDispatchPropagatesStoppedContexts checks reply cancellation and its IPC exit code.
func TestDispatchPropagatesStoppedContexts(t *testing.T) {
	expired, expireCancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer expireCancel()
	tests := []struct {
		name          string
		ctx           context.Context
		opcode        protocol.Opcode
		payload       protocol.Payload
		wantErr       error
		wantUnhandled bool
	}{
		{name: "canceled creation", ctx: cancelledContext(), opcode: protocol.CreateTopic, payload: protocol.NewCreateTopicPayload("events"), wantErr: context.Canceled},
		{name: "expired creation", ctx: expired, opcode: protocol.CreateTopic, payload: protocol.NewCreateTopicPayload("events"), wantErr: context.DeadlineExceeded},
		{name: "canceled listing", ctx: cancelledContext(), opcode: protocol.ListTopic, payload: protocol.NewListTopicPayload(), wantErr: context.Canceled},
		{name: "expired listing", ctx: expired, opcode: protocol.ListTopic, payload: protocol.NewListTopicPayload(), wantErr: context.DeadlineExceeded},
		{name: "canceled check", ctx: cancelledContext(), opcode: protocol.CheckTopic, payload: protocol.NewCheckTopicPayload("events"), wantErr: context.Canceled},
		{name: "expired check", ctx: expired, opcode: protocol.CheckTopic, payload: protocol.NewCheckTopicPayload("events"), wantErr: context.DeadlineExceeded},
		{name: "canceled production rejection", ctx: cancelledContext(), opcode: protocol.ProduceMessage, payload: protocol.NewProduceMessagePayload("missing", protocol.NewMessage(nil, nil)), wantErr: context.Canceled},
		{name: "expired production rejection", ctx: expired, opcode: protocol.ProduceMessage, payload: protocol.NewProduceMessagePayload("missing", protocol.NewMessage(nil, nil)), wantErr: context.DeadlineExceeded},
		{name: "canceled subscription rejection", ctx: cancelledContext(), opcode: protocol.TopicSubscription, payload: protocol.NewTopicSubscriptionPayload("consumer-1", "missing", "", nil), wantErr: context.Canceled},
		{name: "expired subscription rejection", ctx: expired, opcode: protocol.TopicSubscription, payload: protocol.NewTopicSubscriptionPayload("consumer-1", "missing", "", nil), wantErr: context.DeadlineExceeded},
		{name: "canceled consumer info", ctx: cancelledContext(), opcode: protocol.ConsumerInfo, payload: protocol.NewConsumerInfoPayload("consumer-1"), wantErr: context.Canceled},
		{name: "expired consumer info", ctx: expired, opcode: protocol.ConsumerInfo, payload: protocol.NewConsumerInfoPayload("consumer-1"), wantErr: context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			inbound := newServerClientInbox(t)
			data, err := protocol.NewData(tt.opcode, protocol.NewClientMetadata(inbound.IPCPath()), tt.payload)
			if err != nil {
				t.Fatalf("NewData(%v, %q) during setup error = %v, want nil", tt.opcode, inbound.IPCPath(), err)
			}
			code, err := app.dispatch(tt.ctx, lifecycle.GracefulShutdown{}, data)
			if code != exitcode.IPC || !errors.Is(err, tt.wantErr) || !errors.Is(err, response.ErrReply) {
				t.Errorf("dispatch(%v) with %s = %d, %v, want %d, %v and %v", tt.opcode, tt.name, code, err, exitcode.IPC, tt.wantErr, response.ErrReply)
			}
			if got := errors.Is(err, errUnhandledOpcode); got != tt.wantUnhandled {
				t.Errorf("dispatch(%v) with %s matches %v = %t, want %t", tt.opcode, tt.name, errUnhandledOpcode, got, tt.wantUnhandled)
			}
		})
	}
}

// fillServerClientInbox fills a queue with shutdown frames and returns their count.
func fillServerClientInbox(t *testing.T, inbound *ipc.Inbound) int {
	t.Helper()
	data, err := protocol.NewData(protocol.ServerShutdown, protocol.NewServerMetadata(), protocol.NewServerShutdownPayload())
	if err != nil {
		t.Fatalf("NewData(ServerShutdown) during setup error = %v, want nil", err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(ServerShutdown) during setup error = %v, want nil", err)
	}
	sender, err := mqueue.NewSender(inbound.IPCPath())
	if err != nil {
		t.Fatalf("NewSender(%q) during setup error = %v, want nil", inbound.IPCPath(), err)
	}
	t.Cleanup(func() {
		if err := sender.Close(); err != nil {
			t.Errorf("Close(%q) after filling the queue error = %v, want nil", inbound.IPCPath(), err)
		}
	})
	for count := 0; ; count++ {
		err := sender.TimedSend(frame, time.Now())
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return count
		}
		if err != nil {
			t.Fatalf("TimedSend(ServerShutdown) to %q at frame %d error = %v, want nil or %v", inbound.IPCPath(), count, err, os.ErrDeadlineExceeded)
		}
	}
}

// TestDispatchRejectsFullClientQueueImmediately checks immediate failure with a live listener context.
func TestDispatchRejectsFullClientQueueImmediately(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload protocol.Payload
	}{
		{name: "creation", opcode: protocol.CreateTopic, payload: protocol.NewCreateTopicPayload("events")},
		{name: "listing", opcode: protocol.ListTopic, payload: protocol.NewListTopicPayload()},
		{name: "check", opcode: protocol.CheckTopic, payload: protocol.NewCheckTopicPayload("events")},
		{name: "production rejection", opcode: protocol.ProduceMessage, payload: protocol.NewProduceMessagePayload("missing", protocol.NewMessage(nil, nil))},
		{name: "subscription rejection", opcode: protocol.TopicSubscription, payload: protocol.NewTopicSubscriptionPayload("consumer-1", "missing", "", nil)},
		{name: "consumer info rejection", opcode: protocol.ConsumerInfo, payload: protocol.NewConsumerInfoPayload("consumer-1")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			inbound := newServerClientInbox(t)
			fillServerClientInbox(t, inbound)
			data, err := protocol.NewData(tt.opcode, protocol.NewClientMetadata(inbound.IPCPath()), tt.payload)
			if err != nil {
				t.Fatalf("NewData(%v, %q) during setup error = %v, want nil", tt.opcode, inbound.IPCPath(), err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
			defer cancel()
			if code, err := app.dispatch(ctx, lifecycle.GracefulShutdown{}, data); code != exitcode.IPC || !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("dispatch(%v, %q) with a full client queue = %d, %v, want %d and %v", tt.opcode, inbound.IPCPath(), code, err, exitcode.IPC, os.ErrDeadlineExceeded)
			}
			if err := ctx.Err(); err != nil {
				t.Errorf("listener context after dispatch(%v) to a full queue error = %v, want nil", tt.opcode, err)
			}
		})
	}
}

// TestDispatchRejectsFullProductionReplyQueueImmediately checks immediate confirmation failure.
func TestDispatchRejectsFullProductionReplyQueueImmediately(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	app := &application{topicManager: topic.NewManager()}
	inbound := newServerClientInbox(t)
	metadata := protocol.NewClientMetadata(inbound.IPCPath())
	if err := app.topicManager.CreateTopic(ctx, ctx, lifecycle.GracefulShutdown{}, *metadata, *protocol.NewCreateTopicPayload("events")); err != nil {
		t.Errorf("CreateTopic(events) during setup error = %v, want nil", err)
		return
	}
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	fillServerClientInbox(t, inbound)
	data, err := protocol.NewData(protocol.ProduceMessage, metadata, protocol.NewProduceMessagePayload("events", protocol.NewMessage(nil, nil)))
	if err != nil {
		t.Errorf("NewData(ProduceMessage, events) during setup error = %v, want nil", err)
		return
	}
	if code, err := app.dispatch(ctx, lifecycle.GracefulShutdown{}, data); code != exitcode.IPC || !errors.Is(err, os.ErrDeadlineExceeded) || !errors.Is(err, response.ErrReply) {
		t.Errorf("dispatch(ProduceMessage, events) with a full client queue = %d, %v, want %d, %v and %v", code, err, exitcode.IPC, os.ErrDeadlineExceeded, response.ErrReply)
	}
	if err := ctx.Err(); err != nil {
		t.Errorf("listener context after dispatch(ProduceMessage, events) to a full queue error = %v, want nil", err)
	}
}

// TestDispatchReturnsHandlerErrors checks connection failures and their general exit code.
func TestDispatchReturnsHandlerErrors(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload protocol.Payload
	}{
		{name: "creation", opcode: protocol.CreateTopic, payload: protocol.NewCreateTopicPayload("events")},
		{name: "check", opcode: protocol.CheckTopic, payload: protocol.NewCheckTopicPayload("events")},
		{name: "subscription", opcode: protocol.TopicSubscription, payload: protocol.NewTopicSubscriptionPayload("consumer-1", "missing", "", nil)},
		{name: "production", opcode: protocol.ProduceMessage, payload: protocol.NewProduceMessagePayload("events", protocol.NewMessage(nil, nil))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			ipcPath := ipc.ClientQueuePrefix + "invalid/queue"
			data, err := protocol.NewData(tt.opcode, protocol.NewClientMetadata(ipcPath), tt.payload)
			if err != nil {
				t.Fatalf("NewData(%v, %q) during setup error = %v, want nil", tt.opcode, ipcPath, err)
			}
			if code, err := app.dispatch(t.Context(), lifecycle.GracefulShutdown{}, data); code != exitcode.General || !errors.Is(err, mqueue.ErrInvalidName) {
				t.Errorf("dispatch(%v, %q) = %d, %v, want %d and %v", tt.opcode, ipcPath, code, err, exitcode.General, mqueue.ErrInvalidName)
			}
		})
	}
}

// TestDispatchPropagatesProductionCancellation checks errors from the topic channel.
func TestDispatchPropagatesProductionCancellation(t *testing.T) {
	expired, expireCancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer expireCancel()
	tests := []struct {
		name    string
		ctx     context.Context
		wantErr error
	}{
		{name: "canceled", ctx: cancelledContext(), wantErr: context.Canceled},
		{name: "expired", ctx: expired, wantErr: context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &application{topicManager: topic.NewManager()}
			inbound := newServerClientInbox(t)
			metadata := protocol.NewClientMetadata(inbound.IPCPath())
			if err := app.topicManager.CreateTopic(t.Context(), t.Context(), lifecycle.GracefulShutdown{}, *metadata, *protocol.NewCreateTopicPayload("events")); err != nil {
				t.Fatalf("CreateTopic(events) during setup error = %v, want nil", err)
			}
			receiveServerReply(t, inbound, protocol.CreateTopicReply)
			data, err := protocol.NewData(protocol.ProduceMessage, metadata, protocol.NewProduceMessagePayload("events", protocol.NewMessage(nil, nil)))
			if err != nil {
				t.Fatalf("NewData(ProduceMessage, events) during setup error = %v, want nil", err)
			}
			code, err := app.dispatch(tt.ctx, lifecycle.GracefulShutdown{}, data)
			if code != exitcode.General || !errors.Is(err, tt.wantErr) || errors.Is(err, response.ErrReply) {
				t.Errorf("dispatch(ProduceMessage, events) with %s context = %d, %v, want %d and %v from the topic", tt.name, code, err, exitcode.General, tt.wantErr)
			}
		})
	}
}

// TestDispatchProducesWithoutManualReceiver checks the live topic receiver.
func TestDispatchProducesWithoutManualReceiver(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	app := &application{topicManager: topic.NewManager()}
	inbound := newServerClientInbox(t)
	metadata := protocol.NewClientMetadata(inbound.IPCPath())
	if err := app.topicManager.CreateTopic(ctx, ctx, lifecycle.GracefulShutdown{}, *metadata, *protocol.NewCreateTopicPayload("events")); err != nil {
		t.Fatalf("CreateTopic(events) during setup error = %v, want nil", err)
	}
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	data, err := protocol.NewData(protocol.ProduceMessage, metadata, protocol.NewProduceMessagePayload("events", protocol.NewMessage(nil, nil)))
	if err != nil {
		t.Fatalf("NewData(ProduceMessage, events) during setup error = %v, want nil", err)
	}
	if code, err := app.dispatch(ctx, lifecycle.GracefulShutdown{}, data); code != exitcode.Success || err != nil {
		t.Errorf("dispatch(ProduceMessage, events) with the topic receiver = %d, %v, want %d and nil", code, err, exitcode.Success)
		return
	}
	data = receiveServerReply(t, inbound, protocol.ProduceMessageReply)
	if _, ok := data.Payload().(*protocol.ProduceMessageReplyPayload); !ok {
		t.Errorf("dispatch(ProduceMessage, events) reply payload = %T, want *protocol.ProduceMessageReplyPayload", data.Payload())
	}
	if err := ctx.Err(); err != nil {
		t.Errorf("listener context after dispatch(ProduceMessage, events) error = %v, want nil", err)
	}
}

// TestDispatchRejectsProductionDuringShutdown checks signal transmission to the handler.
func TestDispatchRejectsProductionDuringShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	app := &application{topicManager: topic.NewManager()}
	inbound := newServerClientInbox(t)
	metadata := protocol.NewClientMetadata(inbound.IPCPath())
	if err := app.topicManager.CreateTopic(ctx, ctx, lifecycle.GracefulShutdown{}, *metadata, *protocol.NewCreateTopicPayload("events")); err != nil {
		t.Errorf("CreateTopic(events) during setup error = %v, want nil", err)
		return
	}
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	requested := make(chan struct{})
	shutdown := lifecycle.NewGracefulShutdown(requested)
	close(requested)
	data, err := protocol.NewData(protocol.ProduceMessage, metadata, protocol.NewProduceMessagePayload("events", protocol.NewMessage(nil, nil)))
	if err != nil {
		t.Errorf("NewData(ProduceMessage, events) error = %v, want nil", err)
		return
	}
	if code, err := app.dispatch(ctx, shutdown, data); code != exitcode.Success || err != nil {
		t.Errorf("dispatch(ProduceMessage, events) during shutdown = %d, %v, want %d and nil after rejection", code, err, exitcode.Success)
		return
	}
	data = receiveServerReply(t, inbound, protocol.ServerShutdown)
	if _, ok := data.Payload().(*protocol.ServerShutdownPayload); !ok {
		t.Errorf("production rejection during shutdown payload = %T, want *protocol.ServerShutdownPayload", data.Payload())
	}
}

// TestListenProducesWithoutBlockingRequests checks production followed by a query over IPC.
func TestListenProducesWithoutBlockingRequests(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	for i := 0; i < 8; i++ {
		data, err := protocol.NewData(protocol.ProduceMessage, protocol.NewClientMetadata(inbound.IPCPath()),
			protocol.NewProduceMessagePayload("events", protocol.NewMessage([]byte("key"), []byte{byte(i)})))
		if err != nil {
			t.Errorf("NewData(ProduceMessage, sequence %d) error = %v, want nil", i, err)
			return
		}
		frame, err := protocol.Encode(data)
		if err != nil {
			t.Errorf("Encode(ProduceMessage, sequence %d) error = %v, want nil", i, err)
			return
		}
		send(t, app.inbound.IPCPath(), string(frame))
		data = receiveServerReply(t, inbound, protocol.ProduceMessageReply)
		if _, ok := data.Payload().(*protocol.ProduceMessageReplyPayload); !ok {
			t.Errorf("ProduceMessage(events, sequence %d) reply payload = %T, want *protocol.ProduceMessageReplyPayload", i, data.Payload())
		}
	}
	sendCheckRequest(t, app, inbound.IPCPath(), "events")
	receiveServerReply(t, inbound, protocol.CheckTopicReply)
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after production, query and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenRejectsProductionForMissingTopic checks rejection and continued service over IPC.
func TestListenRejectsProductionForMissingTopic(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	data, err := protocol.NewData(protocol.ProduceMessage, protocol.NewClientMetadata(inbound.IPCPath()), protocol.NewProduceMessagePayload("events", protocol.NewMessage(nil, nil)))
	if err != nil {
		t.Fatalf("NewData(ProduceMessage, events) during setup error = %v, want nil", err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(ProduceMessage, events) during setup error = %v, want nil", err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
	data = receiveServerReply(t, inbound, protocol.ErrorReply)
	reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
	if !ok {
		t.Errorf("ProduceMessage(events) before creation payload = %T, want *protocol.ErrorReplyPayload", data.Payload())
	} else if reply.Kind() != protocol.TopicNotFound || reply.Reason() == "" {
		t.Errorf("ProduceMessage(events) before creation rejection = %v, %q, want %v and a nonempty reason", reply.Kind(), reply.Reason(), protocol.TopicNotFound)
	}
	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after rejecting production, creating a topic and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestDispatchForwardsSubscriptionShutdown checks signal transmission to the handler.
func TestDispatchForwardsSubscriptionShutdown(t *testing.T) {
	app := &application{topicManager: topic.NewManager()}
	inbound := newServerClientInbox(t)
	requested := make(chan struct{})
	shutdown := lifecycle.NewGracefulShutdown(requested)
	close(requested)
	data, err := protocol.NewData(protocol.TopicSubscription, protocol.NewClientMetadata(inbound.IPCPath()),
		protocol.NewTopicSubscriptionPayload("consumer-1", "events", "user/", nil))
	if err != nil {
		t.Errorf("NewData(TopicSubscription, consumer-1, events) error = %v, want nil", err)
		return
	}
	if code, err := app.dispatch(t.Context(), shutdown, data); code != exitcode.Success || err != nil {
		t.Errorf("dispatch(TopicSubscription, consumer-1, events) during shutdown = %d, %v, want %d and nil", code, err, exitcode.Success)
		return
	}
	data = receiveServerReply(t, inbound, protocol.ServerShutdown)
	if _, ok := data.Payload().(*protocol.ServerShutdownPayload); !ok {
		t.Errorf("subscription during shutdown payload = %T, want *protocol.ServerShutdownPayload", data.Payload())
	}
}

// TestListenRepliesWithConsumerInfo checks querying another subscriber over IPC.
func TestListenRepliesWithConsumerInfo(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	subscriber, err := ipc.NewInbound(inbound.IPCPath()+".subscriber", protocol.Decode)
	if err != nil {
		t.Fatalf("NewInbound(subscriber) during setup error = %v, want nil", err)
	}
	t.Cleanup(func() {
		if err := subscriber.Drop(); err != nil {
			t.Errorf("Drop(subscriber) error = %v, want nil", err)
		}
	})
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	offset := uint32(42)
	data, err := protocol.NewData(protocol.TopicSubscription, protocol.NewClientMetadata(subscriber.IPCPath()),
		protocol.NewTopicSubscriptionPayload("subscriber-1", "events", "é/猫/", &offset))
	if err != nil {
		t.Fatalf("NewData(TopicSubscription, subscriber-1) during setup error = %v, want nil", err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(TopicSubscription, subscriber-1) during setup error = %v, want nil", err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
	receiveServerReply(t, subscriber, protocol.TopicSubscriptionReply)
	data, err = protocol.NewData(protocol.ConsumerInfo, protocol.NewClientMetadata(inbound.IPCPath()),
		protocol.NewConsumerInfoPayload("subscriber-1"))
	if err != nil {
		t.Fatalf("NewData(ConsumerInfo, subscriber-1) error = %v, want nil", err)
	}
	frame, err = protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(ConsumerInfo, subscriber-1) error = %v, want nil", err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
	data = receiveServerReply(t, inbound, protocol.ConsumerInfoReply)
	reply, ok := data.Payload().(*protocol.ConsumerInfoReplyPayload)
	if !ok {
		t.Errorf("ConsumerInfo(subscriber-1) payload = %T, want *protocol.ConsumerInfoReplyPayload", data.Payload())
	} else if reply.Client() != "subscriber-1" || reply.Topic() != "events" || reply.Offset() != offset || reply.Prefix() != "é/猫/" || reply.IPC() != subscriber.IPCPath() {
		t.Errorf("ConsumerInfo(subscriber-1) payload = %+v, want events, offset %d, prefix é/猫/ and IPC %q", reply, offset, subscriber.IPCPath())
	}
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after ConsumerInfo and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenCommitsAcknowledgements checks delivery and immediately queryable progress over IPC.
func TestListenCommitsAcknowledgements(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	producer, err := ipc.NewInbound(inbound.IPCPath()+".producer", protocol.Decode)
	if err != nil {
		t.Fatalf("NewInbound(producer) during setup error = %v, want nil", err)
	}
	t.Cleanup(func() {
		if err := producer.Drop(); err != nil {
			t.Errorf("Drop(producer) error = %v, want nil", err)
		}
	})
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	request := func(ipcPath string, opcode protocol.Opcode, payload protocol.Payload) {
		data, err := protocol.NewData(opcode, protocol.NewClientMetadata(ipcPath), payload)
		if err != nil {
			t.Fatalf("NewData(%v) error = %v, want nil", opcode, err)
		}
		frame, err := protocol.Encode(data)
		if err != nil {
			t.Fatalf("Encode(%v) error = %v, want nil", opcode, err)
		}
		send(t, app.inbound.IPCPath(), string(frame))
	}
	sendCreateRequest(t, app, producer.IPCPath(), "events")
	receiveServerReply(t, producer, protocol.CreateTopicReply)
	for offset := 0; offset < 2; offset++ {
		request(producer.IPCPath(), protocol.ProduceMessage, protocol.NewProduceMessagePayload("events", protocol.NewMessage([]byte("key"), []byte{byte(offset)})))
		receiveServerReply(t, producer, protocol.ProduceMessageReply)
	}
	request(inbound.IPCPath(), protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload("subscriber", "events", "", nil))
	receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
	for offset := uint32(0); offset < 2; offset++ {
		data := receiveServerReply(t, inbound, protocol.MessageDelivery)
		delivery, ok := data.Payload().(*protocol.MessageDeliveryPayload)
		if !ok {
			t.Fatalf("MessageDelivery(%d) payload = %T, want *protocol.MessageDeliveryPayload", offset, data.Payload())
		}
		if message := delivery.Message(); message.Offset() != offset || string(message.Key()) != "key" || len(message.Value()) != 1 || message.Value()[0] != byte(offset) {
			t.Errorf("MessageDelivery(%d) = offset %d, key %x, value %x, want key and value %x", offset, message.Offset(), message.Key(), message.Value(), []byte{byte(offset)})
		}
		request(inbound.IPCPath(), protocol.Acknowledgement, protocol.NewAcknowledgementPayload("subscriber", offset+1))
		request(producer.IPCPath(), protocol.ConsumerInfo, protocol.NewConsumerInfoPayload("subscriber"))
		data = receiveServerReply(t, producer, protocol.ConsumerInfoReply)
		info, ok := data.Payload().(*protocol.ConsumerInfoReplyPayload)
		if !ok || info.Offset() != offset+1 {
			t.Errorf("ConsumerInfo(subscriber) after ACK(%d) = %+v, want saved offset %d", offset+1, data.Payload(), offset+1)
		}
	}
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after delivery, ACK and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenDisconnectsConsumer checks immediate name reuse and metadata preservation over IPC.
func TestListenDisconnectsConsumer(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	request := func(opcode protocol.Opcode, payload protocol.Payload) {
		t.Helper()
		data, err := protocol.NewData(opcode, protocol.NewClientMetadata(inbound.IPCPath()), payload)
		if err != nil {
			t.Fatalf("NewData(%v) error = %v, want nil", opcode, err)
		}
		frame, err := protocol.Encode(data)
		if err != nil {
			t.Fatalf("Encode(%v) error = %v, want nil", opcode, err)
		}
		send(t, app.inbound.IPCPath(), string(frame))
	}
	request(protocol.CreateTopic, protocol.NewCreateTopicPayload("events"))
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	offset := uint32(42)
	request(protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload("subscriber", "events", "user/", &offset))
	receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
	request(protocol.ConsumerDisconnect, protocol.NewConsumerDisconnectPayload("subscriber"))
	request(protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload("subscriber", "events", "user/", nil))
	receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
	request(protocol.ConsumerInfo, protocol.NewConsumerInfoPayload("subscriber"))
	data := receiveServerReply(t, inbound, protocol.ConsumerInfoReply)
	info, ok := data.Payload().(*protocol.ConsumerInfoReplyPayload)
	if !ok || info.Client() != "subscriber" || info.Topic() != "events" || info.Offset() != offset || info.Prefix() != "user/" || info.IPC() != inbound.IPCPath() {
		t.Errorf("ConsumerInfo(subscriber) after disconnect and resubscribe = %+v, want events, offset %d, user/ and IPC %q", data.Payload(), offset, inbound.IPCPath())
	}
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after disconnect, resubscribe and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenRejectsSubscriptionForMissingTopic checks subscription routing over IPC.
func TestListenRejectsSubscriptionForMissingTopic(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	data, err := protocol.NewData(protocol.TopicSubscription, protocol.NewClientMetadata(inbound.IPCPath()),
		protocol.NewTopicSubscriptionPayload("consumer-1", "events", "user/", nil))
	if err != nil {
		t.Fatalf("NewData(TopicSubscription, consumer-1, events) error = %v, want nil", err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(TopicSubscription, consumer-1, events) error = %v, want nil", err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
	data = receiveServerReply(t, inbound, protocol.ErrorReply)
	reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
	if !ok || reply.Kind() != protocol.TopicNotFound || reply.Reason() == "" {
		t.Errorf("subscription to missing events payload = %+v, want %v with a nonempty reason", data.Payload(), protocol.TopicNotFound)
	}
	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after rejected subscription and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenChecksCurrentTopicState checks existence before and after creation over IPC.
func TestListenChecksCurrentTopicState(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})

	sendCheckRequest(t, app, inbound.IPCPath(), "events")
	data := receiveServerReply(t, inbound, protocol.ErrorReply)
	reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
	if !ok {
		t.Errorf("CheckTopic(events) before creation payload = %T, want *protocol.ErrorReplyPayload", data.Payload())
	} else if reply.Kind() != protocol.TopicNotFound || reply.Reason() == "" {
		t.Errorf("CheckTopic(events) before creation rejection = %v, %q, want %v and a nonempty reason", reply.Kind(), reply.Reason(), protocol.TopicNotFound)
	}

	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	sendCheckRequest(t, app, inbound.IPCPath(), "events")
	data = receiveServerReply(t, inbound, protocol.CheckTopicReply)
	if _, ok := data.Payload().(*protocol.CheckTopicReplyPayload); !ok {
		t.Errorf("CheckTopic(events) after creation payload = %T, want *protocol.CheckTopicReplyPayload", data.Payload())
	}

	c.cancel()
	if res := c.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after topic checks and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenPreservesTopicState checks duplicate rejection across successive client requests.
func TestListenPreservesTopicState(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})

	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	data := receiveServerReply(t, inbound, protocol.CreateTopicReply)
	if _, ok := data.Payload().(*protocol.CreateTopicReplyPayload); !ok {
		t.Errorf("first CreateTopic(events) reply payload = %T, want *protocol.CreateTopicReplyPayload", data.Payload())
	}

	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	data = receiveServerReply(t, inbound, protocol.ErrorReply)
	reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
	if !ok {
		t.Errorf("duplicate CreateTopic(events) reply payload = %T, want *protocol.ErrorReplyPayload", data.Payload())
	} else if reply.Kind() != protocol.TopicExists {
		t.Errorf("duplicate CreateTopic(events) rejection = %v, want %v", reply.Kind(), protocol.TopicExists)
	}

	sendCreateRequest(t, app, inbound.IPCPath(), "orders")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	c.cancel()
	res := c.wait(t)
	if res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after creation requests and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenKeepsExistingTopicState checks that starting the listener preserves registered topics.
func TestListenKeepsExistingTopicState(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	if err := app.topicManager.CreateTopic(ctx, ctx, lifecycle.GracefulShutdown{}, metadata, *protocol.NewCreateTopicPayload("events")); err != nil {
		t.Fatalf("CreateTopic(events) before listen() error = %v, want nil", err)
	}
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	c := startCall(t, ctx, "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})

	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	data := receiveServerReply(t, inbound, protocol.ErrorReply)
	reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
	if !ok {
		t.Errorf("CreateTopic(events) registered before listen() reply payload = %T, want *protocol.ErrorReplyPayload", data.Payload())
	} else if reply.Kind() != protocol.TopicExists {
		t.Errorf("CreateTopic(events) registered before listen() rejection = %v, want %v", reply.Kind(), protocol.TopicExists)
	}
	c.cancel()
	res := c.wait(t)
	if res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() with existing topic state after cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenContinuesAfterDroppedReply checks that a full client queue cannot stop dispatch.
func TestListenContinuesAfterDroppedReply(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	queued := fillServerClientInbox(t, inbound)
	stderr := captureStderr(t)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	c := startCall(t, ctx, "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})

	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	stderr.waitFor(t, os.ErrDeadlineExceeded.Error())
	fast := shutdownClientInbox(t, "fast")
	sendCreateRequest(t, app, fast.IPCPath(), "other")
	fastCtx, cancelFast := context.WithTimeout(ctx, time.Second)
	defer cancelFast()
	if data, err := fast.Recv(fastCtx); err != nil || data.Opcode() != protocol.CreateTopicReply {
		t.Fatalf("Recv(fast client) while the first queue remains full = %v, %v, want CreateTopicReply within 1s", data.Opcode(), err)
	}
	for i := 0; i < queued; i++ {
		receiveServerReply(t, inbound, protocol.ServerShutdown)
	}
	sendCreateRequest(t, app, inbound.IPCPath(), "events")
	data := receiveServerReply(t, inbound, protocol.ErrorReply)
	reply, ok := data.Payload().(*protocol.ErrorReplyPayload)
	if !ok {
		t.Errorf("CreateTopic(events) after a dropped reply payload = %T, want *protocol.ErrorReplyPayload", data.Payload())
	} else if reply.Kind() != protocol.TopicExists {
		t.Errorf("CreateTopic(events) after a dropped reply rejection = %v, want %v", reply.Kind(), protocol.TopicExists)
	}
	sendCreateRequest(t, app, inbound.IPCPath(), "orders")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)
	c.cancel()
	res := c.wait(t)
	if res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after a dropped reply, valid requests and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

// TestListenDropsFullHeartbeatRepliesWithoutLogging checks quiet one-attempt replies.
func TestListenDropsFullHeartbeatRepliesWithoutLogging(t *testing.T) {
	app := newTestApplication(t)
	client := newServerClientInbox(t)
	subscriber := shutdownClientInbox(t, "subscriber")
	stderr := captureStderr(t)
	call := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})
	sendCreateRequest(t, app, client.IPCPath(), "events")
	receiveServerReply(t, client, protocol.CreateTopicReply)
	sendShutdownRequest(t, app, subscriber.IPCPath(), protocol.TopicSubscription,
		protocol.NewTopicSubscriptionPayload("subscriber", "events", "", nil))
	receiveServerReply(t, subscriber, protocol.TopicSubscriptionReply)
	fillServerClientInbox(t, subscriber)
	for range 3 {
		sendShutdownRequest(t, app, subscriber.IPCPath(), protocol.ConsumerHeartbeat,
			protocol.NewConsumerHeartbeatPayload("subscriber"))
	}
	sendCheckRequest(t, app, client.IPCPath(), "events")
	receiveServerReply(t, client, protocol.CheckTopicReply)
	call.cancel()
	if res := call.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after heartbeats on a full queue = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
	marker := t.Name()
	logError(marker)
	if err := stderr.pipe.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatalf("SetReadDeadline(stderr) error = %v, want nil", err)
	}
	if line, err := stderr.reader.ReadString('\n'); err != nil || line != marker+"\n" {
		t.Errorf("stderr after heartbeats on a full queue = %q, %v, want only marker %q", line, err, marker)
	}
}

// TestListenIgnoresForeignClientIPC checks routing before processing or replying.
func TestListenIgnoresForeignClientIPC(t *testing.T) {
	tests := []struct {
		name    string
		prefix  string
		topicID string
	}{
		{name: "server queue", prefix: "/operator.server.", topicID: "events"},
		{name: "foreign queue", prefix: "/foreign.", topicID: "events"},
		{name: "similar prefix", prefix: "/operator.client-other.", topicID: "events"},
		{name: "invalid frame", prefix: "/foreign.", topicID: "bad/topic"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := newTestApplication(t)
			client := newServerClientInbox(t)
			path := fmt.Sprintf("%s%d.%s", tt.prefix, os.Getpid(), strings.ReplaceAll(t.Name(), "/", "."))
			foreign, err := ipc.NewInbound(path, protocol.Decode)
			if err != nil {
				t.Fatalf("NewInbound(%q) error = %v, want nil", path, err)
			}
			t.Cleanup(func() {
				if err := foreign.Drop(); err != nil {
					t.Errorf("Drop(%q) error = %v, want nil", path, err)
				}
			})
			stderr := captureStderr(t)
			call := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
				return app.listen(ctx, lifecycle.GracefulShutdown{})
			})
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":{"clientIPC":%q},"payload":{"topic":%q}}`, protocol.CreateTopic, protocol.Client, path, tt.topicID)
			send(t, app.inbound.IPCPath(), frame)
			stderr.waitFor(t, path)
			sendCheckRequest(t, app, client.IPCPath(), "events")
			data := receiveServerReply(t, client, protocol.ErrorReply)
			if reply, ok := data.Payload().(*protocol.ErrorReplyPayload); !ok || reply.Kind() != protocol.TopicNotFound {
				t.Errorf("CheckTopic(events) after foreign request = %#v, want TopicNotFound", data.Payload())
			}
			metadata := *protocol.NewClientMetadata(path)
			if err := response.TrySendToClient(t.Context(), metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload()); err != nil {
				t.Fatalf("TrySendToClient(marker, %q) error = %v, want nil", path, err)
			}
			receiveServerReply(t, foreign, protocol.ServerShutdown)
			call.cancel()
			if res := call.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
				t.Errorf("listen() after ignoring %q = %d, %v, want %d and %v", path, res.Code(), res.Err(), exitcode.Success, context.Canceled)
			}
		})
	}
}

// TestListenDeliversTenThousandMessages checks ordered filtered delivery through IPC.
func TestListenDeliversTenThousandMessages(t *testing.T) {
	const messageCount = uint32(10000)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	app := newTestApplication(t)
	call := startCall(t, ctx, "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.GracefulShutdown{})
	})
	var readers sync.WaitGroup
	defer func() {
		cancel()
		readers.Wait()
		if res := call.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
			t.Errorf("run() after 10000 messages = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
		}
	}()
	producer := shutdownClientInbox(t, "producer")
	request := func(inbound *ipc.Inbound, opcode protocol.Opcode, payload protocol.Payload, reply protocol.Opcode) protocol.Data {
		sendShutdownRequest(t, app, inbound.IPCPath(), opcode, payload)
		return receiveServerReply(t, inbound, reply)
	}
	request(producer, protocol.CreateTopic, protocol.NewCreateTopicPayload("events"), protocol.CreateTopicReply)
	key := func(offset uint32) string {
		if offset%2 == 0 {
			return fmt.Sprintf("a.%d", offset)
		}
		return fmt.Sprintf("b.%d", offset)
	}
	produce := func(offset uint32) {
		message := protocol.NewMessage([]byte(key(offset)), []byte(fmt.Sprint(offset)))
		request(producer, protocol.ProduceMessage, protocol.NewProduceMessagePayload("events", message), protocol.ProduceMessageReply)
	}
	for offset := uint32(0); offset < 1000; offset++ {
		produce(offset)
	}
	consumers := []struct {
		id      string
		prefix  string
		inbound *ipc.Inbound
		offset  uint32
	}{
		{id: "first", prefix: "a", offset: messageCount - 1},
		{id: "second", prefix: "b", offset: messageCount},
		{id: "all", offset: messageCount},
	}
	results := make(chan error, len(consumers))
	for i := range consumers {
		c := &consumers[i]
		c.inbound = shutdownClientInbox(t, c.id)
		request(c.inbound, protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload(c.id, "events", c.prefix, nil), protocol.TopicSubscriptionReply)
		outbound, err := ipc.NewOutbound(app.inbound.IPCPath(), protocol.Encode)
		if err != nil {
			t.Fatalf("NewOutbound(ACK, %s) error = %v, want nil", c.id, err)
		}
		t.Cleanup(func() {
			if err := outbound.Close(); err != nil {
				t.Errorf("Close(ACK, %s) error = %v, want nil", c.id, err)
			}
		})
		readers.Add(1)
		go func() {
			defer readers.Done()
			for offset := uint32(0); offset < messageCount; offset++ {
				if !strings.HasPrefix(key(offset), c.prefix) {
					continue
				}
				data, err := c.inbound.Recv(ctx)
				if err != nil {
					results <- fmt.Errorf("Recv(%s, offset %d): %w", c.id, offset, err)
					return
				}
				payload, ok := data.Payload().(*protocol.MessageDeliveryPayload)
				if !ok || data.Emitter() != protocol.Server || data.Opcode() != protocol.MessageDelivery {
					results <- fmt.Errorf("Recv(%s, offset %d) = %v/%v/%T, want server MessageDelivery", c.id, offset, data.Emitter(), data.Opcode(), data.Payload())
					return
				}
				message := payload.Message()
				if message.Offset() != offset || string(message.Key()) != key(offset) || string(message.Value()) != fmt.Sprint(offset) {
					results <- fmt.Errorf("Recv(%s) = offset %d, key %q, value %q, want %d, %q, %q", c.id, message.Offset(), message.Key(), message.Value(), offset, key(offset), fmt.Sprint(offset))
					return
				}
				ack, err := protocol.NewData(protocol.Acknowledgement, protocol.NewClientMetadata(c.inbound.IPCPath()), protocol.NewAcknowledgementPayload(c.id, offset+1))
				if err == nil {
					err = outbound.Send(ctx, ack)
				}
				if err != nil {
					results <- fmt.Errorf("ACK(%s, %d): %w", c.id, offset+1, err)
					return
				}
			}
			results <- nil
		}()
	}
	for offset := uint32(1000); offset < messageCount; offset++ {
		produce(offset)
	}
	for range consumers {
		if err := <-results; err != nil {
			t.Errorf("delivery of 10000 messages error = %v, want ordered delivery without missing or duplicate offsets", err)
		}
	}
	readers.Wait()
	if t.Failed() {
		return
	}
	for _, c := range consumers {
		data := request(c.inbound, protocol.ConsumerInfo, protocol.NewConsumerInfoPayload(c.id), protocol.ConsumerInfoReply)
		if info, ok := data.Payload().(*protocol.ConsumerInfoReplyPayload); !ok || info.Offset() != c.offset {
			t.Errorf("ConsumerInfo(%s) after delivery = %#v, want committed offset %d", c.id, data.Payload(), c.offset)
		}
	}
}

// TestListenContinuesAfterHandlerError checks recovery when a client reply cannot be sent.
func TestListenContinuesAfterHandlerError(t *testing.T) {
	app := newTestApplication(t)
	inbound := newServerClientInbox(t)
	stderr := captureStderr(t)
	c := startCall(t, t.Context(), "listen()", func(ctx context.Context) (int, error) {
		return app.listen(ctx, lifecycle.GracefulShutdown{})
	})

	sendCreateRequest(t, app, ipc.ClientQueuePrefix+"invalid/queue", "events")
	stderr.waitFor(t, mqueue.ErrInvalidName.Error())
	sendCreateRequest(t, app, inbound.IPCPath(), "orders")
	receiveServerReply(t, inbound, protocol.CreateTopicReply)

	c.cancel()
	res := c.wait(t)
	if res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
		t.Errorf("listen() after a reply failure, a valid request and cancellation = %d, %v, want %d and %v", res.Code(), res.Err(), exitcode.Success, context.Canceled)
	}
}

func shutdownClientInbox(t *testing.T, suffix string) *ipc.Inbound {
	t.Helper()
	path := fmt.Sprintf("%sshutdown.%d.%s.%s", ipc.ClientQueuePrefix, os.Getpid(), strings.ReplaceAll(t.Name(), "/", "."), suffix)
	inbound, err := ipc.NewInbound(path, protocol.Decode)
	if err != nil {
		t.Fatalf("NewInbound(%q) error = %v, want nil", path, err)
	}
	t.Cleanup(func() {
		if err := inbound.Drop(); err != nil {
			t.Errorf("Drop(%q) by client after server shutdown error = %v, want nil", path, err)
		}
		if err := tryConnect(t, path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("NewSender(%q) after client cleanup error = %v, want %v", path, err, os.ErrNotExist)
		}
	})
	return inbound
}

func sendShutdownRequest(t *testing.T, app *application, clientIPC string, opcode protocol.Opcode, payload protocol.Payload) {
	t.Helper()
	data, err := protocol.NewData(opcode, protocol.NewClientMetadata(clientIPC), payload)
	if err != nil {
		t.Fatalf("NewData(%v) error = %v, want nil", opcode, err)
	}
	frame, err := protocol.Encode(data)
	if err != nil {
		t.Fatalf("Encode(%v) error = %v, want nil", opcode, err)
	}
	send(t, app.inbound.IPCPath(), string(frame))
}

// TestRunShutdownNotifiesActiveConsumers checks notification and client ownership of queues.
func TestRunShutdownNotifiesActiveConsumers(t *testing.T) {
	app := newTestApplication(t)
	requested := make(chan struct{})
	c := startCall(t, t.Context(), "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.NewGracefulShutdown(requested))
	})
	producer := newServerClientInbox(t)
	sendCreateRequest(t, app, producer.IPCPath(), "events")
	receiveServerReply(t, producer, protocol.CreateTopicReply)
	consumers := []*ipc.Inbound{shutdownClientInbox(t, "first"), shutdownClientInbox(t, "second")}
	for i, inbound := range consumers {
		sendShutdownRequest(t, app, inbound.IPCPath(), protocol.TopicSubscription,
			protocol.NewTopicSubscriptionPayload(fmt.Sprintf("subscriber-%d", i), "events", "", nil))
		receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
	}
	started := time.Now()
	close(requested)
	for _, inbound := range consumers {
		receiveServerReply(t, inbound, protocol.ServerShutdown)
	}
	res := c.wait(t)
	if res.Code() != exitcode.Success || res.Err() != nil {
		t.Errorf("run() with two active consumers = %d, %v, want %d and nil", res.Code(), res.Err(), exitcode.Success)
	}
	if elapsed := time.Since(started); elapsed >= gracePeriod {
		t.Errorf("shutdown with no pending ACK took %v, want less than %v", elapsed, gracePeriod)
	}
	if !app.readyToFinish() {
		t.Error("readyToFinish() after shutdown = false, want true")
	}
	for _, inbound := range consumers {
		if err := tryConnect(t, inbound.IPCPath()); err != nil {
			t.Errorf("NewSender(%q) after shutdown error = %v, want nil until client cleanup", inbound.IPCPath(), err)
		}
	}
}

// TestRunShutdownWaitsForACKOrDeadline checks early completion and the five-second bound.
func TestRunShutdownWaitsForACKOrDeadline(t *testing.T) {
	for _, ack := range []bool{true, false} {
		t.Run(fmt.Sprintf("ack_%t", ack), func(t *testing.T) {
			app := newTestApplication(t)
			requested := make(chan struct{})
			c := startCall(t, t.Context(), "run()", func(ctx context.Context) (int, error) {
				return app.run(ctx, lifecycle.NewGracefulShutdown(requested))
			})
			producer := newServerClientInbox(t)
			inbound := shutdownClientInbox(t, "consumer")
			sendCreateRequest(t, app, producer.IPCPath(), "events")
			receiveServerReply(t, producer, protocol.CreateTopicReply)
			sendShutdownRequest(t, app, producer.IPCPath(), protocol.ProduceMessage,
				protocol.NewProduceMessagePayload("events", protocol.NewMessage([]byte("key"), []byte("value"))))
			receiveServerReply(t, producer, protocol.ProduceMessageReply)
			sendShutdownRequest(t, app, inbound.IPCPath(), protocol.TopicSubscription,
				protocol.NewTopicSubscriptionPayload("subscriber", "events", "", nil))
			receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
			receiveServerReply(t, inbound, protocol.MessageDelivery)
			started := time.Now()
			deadline := time.NewTimer(gracePeriod)
			defer deadline.Stop()
			close(requested)
			receiveServerReply(t, inbound, protocol.ServerShutdown)
			if app.readyToFinish() {
				t.Error("readyToFinish() with ACK(1) pending = true, want false")
			}
			sendShutdownRequest(t, app, producer.IPCPath(), protocol.ProduceMessage,
				protocol.NewProduceMessagePayload("events", protocol.NewMessage(nil, nil)))
			receiveServerReply(t, producer, protocol.ServerShutdown)
			sendShutdownRequest(t, app, producer.IPCPath(), protocol.TopicSubscription,
				protocol.NewTopicSubscriptionPayload("new-subscriber", "events", "", nil))
			receiveServerReply(t, producer, protocol.ServerShutdown)
			var offset uint32
			if ack {
				offset = 1
				sendShutdownRequest(t, app, inbound.IPCPath(), protocol.Acknowledgement,
					protocol.NewAcknowledgementPayload("subscriber", offset))
				c.wait(t)
			} else {
				select {
				case c.result = <-c.done:
					c.returned = true
				case <-deadline.C:
					t.Fatalf("run() with an unacknowledged delivery did not stop within %v", gracePeriod)
				}
			}
			elapsed := time.Since(started)
			if elapsed >= gracePeriod {
				t.Errorf("shutdown with ack=%t took %v, want less than %v", ack, elapsed, gracePeriod)
			} else if !ack && elapsed < gracePeriod-shutdownCleanupReserve {
				t.Errorf("forced shutdown without ACK took %v, want at least %v", elapsed, gracePeriod-shutdownCleanupReserve)
			}
			if c.result.Code() != exitcode.Success || c.result.Err() != nil {
				t.Errorf("run() with ack=%t = %d, %v, want %d and nil", ack, c.result.Code(), c.result.Err(), exitcode.Success)
			}
			if !app.readyToFinish() {
				t.Error("readyToFinish() after run returned = false, want true")
			}
			ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
			defer cancel()
			if err := app.topicManager.ConsumerInfo(ctx, *protocol.NewClientMetadata(producer.IPCPath()), *protocol.NewConsumerInfoPayload("subscriber")); err != nil {
				t.Fatalf("ConsumerInfo(subscriber) after shutdown error = %v, want nil", err)
			}
			data := receiveServerReply(t, producer, protocol.ConsumerInfoReply)
			info, ok := data.Payload().(*protocol.ConsumerInfoReplyPayload)
			if !ok || info.Offset() != offset {
				t.Errorf("ConsumerInfo after shutdown with ack=%t = %#v, want offset %d", ack, data.Payload(), offset)
			}
			if err := tryConnect(t, inbound.IPCPath()); err != nil {
				t.Errorf("NewSender(consumer) after shutdown error = %v, want nil until client cleanup", err)
			}
		})
	}
}

// TestRunShutdownWithFullQueue checks the total budget through server queue removal.
func TestRunShutdownWithFullQueue(t *testing.T) {
	app := newTestApplication(t)
	requested := make(chan struct{})
	c := startCall(t, t.Context(), "run()", func(ctx context.Context) (int, error) {
		return app.run(ctx, lifecycle.NewGracefulShutdown(requested))
	})
	producer := newServerClientInbox(t)
	inbound := shutdownClientInbox(t, "consumer")
	sendCreateRequest(t, app, producer.IPCPath(), "events")
	receiveServerReply(t, producer, protocol.CreateTopicReply)
	sendShutdownRequest(t, app, producer.IPCPath(), protocol.ProduceMessage,
		protocol.NewProduceMessagePayload("events", protocol.NewMessage([]byte("key"), []byte("value"))))
	receiveServerReply(t, producer, protocol.ProduceMessageReply)
	sendShutdownRequest(t, app, inbound.IPCPath(), protocol.TopicSubscription,
		protocol.NewTopicSubscriptionPayload("subscriber", "events", "", nil))
	receiveServerReply(t, inbound, protocol.TopicSubscriptionReply)
	receiveServerReply(t, inbound, protocol.MessageDelivery)
	fillServerClientInbox(t, inbound)

	serverIPC := app.inbound.IPCPath()
	started := time.Now()
	deadline := time.NewTimer(gracePeriod)
	defer deadline.Stop()
	close(requested)
	select {
	case c.result = <-c.done:
		c.returned = true
	case <-deadline.C:
		t.Fatalf("run() with a full queue and pending ACK did not stop within %v", gracePeriod)
	}
	if c.result.Code() != exitcode.Success || c.result.Err() != nil {
		t.Errorf("run() with a full queue and pending ACK = %d, %v, want %d and nil", c.result.Code(), c.result.Err(), exitcode.Success)
	}
	if !app.readyToFinish() {
		t.Error("readyToFinish() after shutdown with a full queue = false, want true")
	}
	if err := app.drop(); err != nil {
		t.Errorf("drop() after shutdown with a full queue error = %v, want nil", err)
	}
	app.inbound = nil
	if elapsed := time.Since(started); elapsed >= gracePeriod {
		t.Errorf("shutdown and queue removal with a full queue took %v, want less than %v", elapsed, gracePeriod)
	}
	if err := tryConnect(t, serverIPC); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("NewSender(%q) after server shutdown error = %v, want %v", serverIPC, err, os.ErrNotExist)
	}
	if err := tryConnect(t, inbound.IPCPath()); err != nil {
		t.Errorf("NewSender(consumer) after shutdown with a full queue error = %v, want nil until client cleanup", err)
	}
}

// TestDecodeFrameAcceptsValidFrames checks delegation to the protocol decoder.
func TestDecodeFrameAcceptsValidFrames(t *testing.T) {
	metadata := protocol.NewClientMetadata("/client")
	want, err := protocol.NewData(protocol.ListTopic, metadata, protocol.NewListTopicPayload())
	if err != nil {
		t.Fatalf("NewData(ListTopic) error = %v, want nil", err)
	}
	frame, err := protocol.Encode(want)
	if err != nil {
		t.Fatalf("Encode(ListTopic) error = %v, want nil", err)
	}
	got, err := decodeFrame(frame)
	if err != nil {
		t.Errorf("decodeFrame(ListTopic) error = %v, want nil", err)
		return
	}
	if got.Opcode() != protocol.ListTopic || got.Emitter() != protocol.Client {
		t.Errorf("decodeFrame(ListTopic) envelope = %v/%v, want %v/%v", got.Emitter(), got.Opcode(), protocol.Client, protocol.ListTopic)
	}
	if gotMetadata, ok := got.Metadata().(*protocol.ClientMetadata); !ok || gotMetadata.ClientIPC() != metadata.ClientIPC() {
		t.Errorf("decodeFrame(ListTopic) metadata = %#v, want client IPC %q", got.Metadata(), metadata.ClientIPC())
	}
	if _, ok := got.Payload().(*protocol.ListTopicPayload); !ok {
		t.Errorf("decodeFrame(ListTopic) payload = %T, want *protocol.ListTopicPayload", got.Payload())
	}
}

// TestDecodeFramePreservesReplyMetadata checks routing without accepting invalid data.
func TestDecodeFramePreservesReplyMetadata(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload string
		extra   string
		wantErr error
	}{
		{name: "invalid topic", opcode: protocol.CreateTopic, payload: `{"topic":"bad/topic"}`, wantErr: protocol.ErrInvalidPayload},
		{name: "missing consumer ID", opcode: protocol.ConsumerHeartbeat, payload: `{}`, wantErr: protocol.ErrMissingClientID},
		{name: "unknown opcode", opcode: protocol.Opcode(255), payload: `{}`, wantErr: protocol.ErrUnknownOpcode},
		{name: "unknown field", opcode: protocol.ListTopic, payload: `{}`, extra: `,"unexpected":true`, wantErr: protocol.ErrUnknownField},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":{"clientIPC":"/client"},"payload":%s%s}`, tt.opcode, protocol.Client, tt.payload, tt.extra)
			data, err := decodeFrame([]byte(frame))
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("decodeFrame(%s) error = %v, want %v", tt.name, err, tt.wantErr)
			}
			var decodeErr *frameDecodeError
			if !errors.As(err, &decodeErr) {
				t.Errorf("decodeFrame(%s) error = %T, want *frameDecodeError", tt.name, err)
				return
			}
			if got := decodeErr.metadata.ClientIPC(); got != "/client" {
				t.Errorf("decodeFrame(%s) reply IPC = %q, want /client", tt.name, got)
			}
			if data.Metadata() != nil || data.Payload() != nil {
				t.Errorf("decodeFrame(%s) data = %#v, want no decoded metadata or payload", tt.name, data)
			}
		})
	}
}

// TestDecodeFrameUsesLastMetadata checks replacement without merging earlier fields.
func TestDecodeFrameUsesLastMetadata(t *testing.T) {
	tests := []struct {
		name     string
		metadata string
		wantIPC  string
		wantErr  error
	}{
		{name: "empty replacement", metadata: `{"clientIPC":"/old"},"metadata":{}`, wantErr: protocol.ErrMissingClientIPC},
		{name: "null replacement", metadata: `{"clientIPC":"/old"},"metadata":null`, wantErr: protocol.ErrMissingMetadata},
		{name: "null IPC replacement", metadata: `{"clientIPC":"/old"},"metadata":{"clientIPC":null}`, wantErr: protocol.ErrMissingClientIPC},
		{name: "empty IPC replacement", metadata: `{"clientIPC":"/old"},"metadata":{"clientIPC":""}`, wantErr: protocol.ErrInvalidPayload},
		{name: "new endpoint", metadata: `{"clientIPC":"/old"},"metadata":{"clientIPC":"/new"}`, wantIPC: "/new", wantErr: protocol.ErrInvalidPayload},
		{name: "empty object replaced", metadata: `{},"metadata":{"clientIPC":"/new"}`, wantIPC: "/new", wantErr: protocol.ErrInvalidPayload},
		{name: "null replaced", metadata: `null,"metadata":{"clientIPC":"/new"}`, wantIPC: "/new", wantErr: protocol.ErrInvalidPayload},
		{name: "array replaced", metadata: `[],"metadata":{"clientIPC":"/new"}`, wantIPC: "/new", wantErr: protocol.ErrInvalidPayload},
		{name: "invalid IPC type replaced", metadata: `{"clientIPC":42},"metadata":{"clientIPC":"/new"}`, wantIPC: "/new", wantErr: protocol.ErrInvalidPayload},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":%s,"payload":{"topic":"bad/topic"}}`, protocol.CreateTopic, protocol.Client, tt.metadata)
			data, err := decodeFrame([]byte(frame))
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("decodeFrame(%s) error = %v, want %v", tt.name, err, tt.wantErr)
			}
			var decodeErr *frameDecodeError
			hasReply := errors.As(err, &decodeErr)
			if hasReply != (tt.wantIPC != "") {
				t.Errorf("decodeFrame(%s) reply metadata present = %v, want %v", tt.name, hasReply, tt.wantIPC != "")
			}
			if hasReply && decodeErr.metadata.ClientIPC() != tt.wantIPC {
				t.Errorf("decodeFrame(%s) reply IPC = %q, want %q", tt.name, decodeErr.metadata.ClientIPC(), tt.wantIPC)
			}
			if data.Metadata() != nil || data.Payload() != nil {
				t.Errorf("decodeFrame(%s) data = %#v, want no decoded metadata or payload", tt.name, data)
			}
		})
	}
}

// TestDecodeFrameSkipsNonClientEmitters checks that only client frames supply routing.
func TestDecodeFrameSkipsNonClientEmitters(t *testing.T) {
	tests := []struct {
		name    string
		emitter string
		wantErr error
	}{
		{name: "missing", wantErr: protocol.ErrMissingEmitter},
		{name: "null", emitter: `"emitter":null,`, wantErr: protocol.ErrMissingEmitter},
		{name: "server", emitter: `"emitter":1,`, wantErr: protocol.ErrUnknownField},
		{name: "unknown", emitter: `"emitter":2,`, wantErr: protocol.ErrUnknownEmitter},
		{name: "negative", emitter: `"emitter":-1,`, wantErr: protocol.ErrUnknownEmitter},
		{name: "client replaced by server", emitter: `"emitter":0,"emitter":1,`, wantErr: protocol.ErrUnknownField},
		{name: "client replaced by null", emitter: `"emitter":0,"emitter":null,`, wantErr: protocol.ErrMissingEmitter},
		{name: "client replaced by unknown", emitter: `"emitter":0,"emitter":2,`, wantErr: protocol.ErrUnknownEmitter},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := fmt.Sprintf(`{"opcode":%d,%s"metadata":{"clientIPC":"/client"},"payload":{"topic":"bad/topic"}}`, protocol.CreateTopic, tt.emitter)
			_, err := decodeFrame([]byte(frame))
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("decodeFrame(%s emitter) error = %v, want %v", tt.name, err, tt.wantErr)
			}
			var decodeErr *frameDecodeError
			if errors.As(err, &decodeErr) {
				t.Errorf("decodeFrame(%s emitter) reply metadata = %#v, want no reply endpoint", tt.name, decodeErr.metadata)
			}
		})
	}
}

// TestDecodeFrameRejectsInvalidEmitterTypes checks that recovery preserves type errors.
func TestDecodeFrameRejectsInvalidEmitterTypes(t *testing.T) {
	for _, emitter := range []string{`"client"`, `false`, `[]`, `{}`, `0.5`} {
		t.Run(emitter, func(t *testing.T) {
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%s,"metadata":{"clientIPC":"/client"},"payload":{}}`, protocol.ListTopic, emitter)
			_, err := decodeFrame([]byte(frame))
			var typeErr *json.UnmarshalTypeError
			if !errors.As(err, &typeErr) {
				t.Errorf("decodeFrame(emitter=%s) error = %v, want *json.UnmarshalTypeError", emitter, err)
			}
			var decodeErr *frameDecodeError
			if errors.As(err, &decodeErr) {
				t.Errorf("decodeFrame(emitter=%s) reply metadata = %#v, want no reply endpoint", emitter, decodeErr.metadata)
			}
		})
	}
}

// TestDecodeFramePreservesPayloadError checks wrapping without replacing the decode error.
func TestDecodeFramePreservesPayloadError(t *testing.T) {
	frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":{"clientIPC":"/old"},"metadata":{"clientIPC":"/client"},"payload":{"topic":42}}`, protocol.CreateTopic, protocol.Client)
	_, err := decodeFrame([]byte(frame))
	var typeErr *json.UnmarshalTypeError
	if !errors.As(err, &typeErr) {
		t.Errorf("decodeFrame(topic=42) error = %v, want *json.UnmarshalTypeError", err)
	}
	var decodeErr *frameDecodeError
	if !errors.As(err, &decodeErr) {
		t.Errorf("decodeFrame(topic=42) error = %T, want *frameDecodeError", err)
		return
	}
	if decodeErr.metadata.ClientIPC() != "/client" {
		t.Errorf("decodeFrame(topic=42) reply IPC = %q, want /client", decodeErr.metadata.ClientIPC())
	}
	if cause := errors.Unwrap(decodeErr); typeErr == nil || cause != typeErr || !errors.Is(err, cause) {
		t.Errorf("decodeFrame(topic=42) cause = %v, want the original type error %v in the error chain", cause, typeErr)
	}
	if decodeErr.Error() != decodeErr.err.Error() {
		t.Errorf("decodeFrame(topic=42) error text = %q, want %q", decodeErr.Error(), decodeErr.err.Error())
	}
}

// TestDecodeFrameSkipsUnusableMetadata checks errors with no reply endpoint.
func TestDecodeFrameSkipsUnusableMetadata(t *testing.T) {
	tests := []struct {
		name     string
		metadata string
		wantErr  error
	}{
		{name: "null metadata", metadata: `null`, wantErr: protocol.ErrMissingMetadata},
		{name: "missing IPC", metadata: `{}`, wantErr: protocol.ErrMissingClientIPC},
		{name: "null IPC", metadata: `{"clientIPC":null}`, wantErr: protocol.ErrMissingClientIPC},
		{name: "empty IPC", metadata: `{"clientIPC":""}`, wantErr: protocol.ErrInvalidPayload},
		{name: "IPC replaced by null", metadata: `{"clientIPC":"/client","clientIPC":null}`, wantErr: protocol.ErrMissingClientIPC},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":%s,"payload":{"topic":"bad/topic"}}`, protocol.CreateTopic, protocol.Client, tt.metadata)
			_, err := decodeFrame([]byte(frame))
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("decodeFrame(%s) error = %v, want %v", tt.name, err, tt.wantErr)
			}
			var decodeErr *frameDecodeError
			if errors.As(err, &decodeErr) {
				t.Errorf("decodeFrame(%s) reply metadata = %#v, want no reply endpoint", tt.name, decodeErr.metadata)
			}
		})
	}
}

// TestDecodeFrameRejectsUnreadableJSON checks that invalid JSON cannot supply routing.
func TestDecodeFrameRejectsUnreadableJSON(t *testing.T) {
	_, err := decodeFrame([]byte(`not json`))
	var syntaxErr *json.SyntaxError
	if !errors.As(err, &syntaxErr) {
		t.Errorf("decodeFrame(not json) error = %v, want *json.SyntaxError", err)
	}
	var decodeErr *frameDecodeError
	if errors.As(err, &decodeErr) {
		t.Errorf("decodeFrame(not json) reply metadata = %#v, want no reply endpoint", decodeErr.metadata)
	}
}

// TestDecodeFrameRejectsInvalidMetadataTypes checks malformed reply metadata.
func TestDecodeFrameRejectsInvalidMetadataTypes(t *testing.T) {
	for _, metadata := range []string{`[]`, `42`, `{"clientIPC":42}`} {
		t.Run(metadata, func(t *testing.T) {
			frame := fmt.Sprintf(`{"opcode":%d,"emitter":%d,"metadata":%s,"payload":{}}`, protocol.ListTopic, protocol.Client, metadata)
			_, err := decodeFrame([]byte(frame))
			var typeErr *json.UnmarshalTypeError
			if !errors.As(err, &typeErr) {
				t.Errorf("decodeFrame(metadata=%s) error = %v, want *json.UnmarshalTypeError", metadata, err)
			}
			var decodeErr *frameDecodeError
			if errors.As(err, &decodeErr) {
				t.Errorf("decodeFrame(metadata=%s) reply metadata = %#v, want no reply endpoint", metadata, decodeErr.metadata)
			}
		})
	}
}

func livenessInbox(t *testing.T, suffix string) *ipc.Inbound {
	t.Helper()
	path := fmt.Sprintf("%sactivity.%d.%s.%s", ipc.ClientQueuePrefix, os.Getpid(), strings.ReplaceAll(t.Name(), "/", "."), suffix)
	inbound, err := ipc.NewInbound(path, protocol.Decode)
	if err != nil {
		t.Fatalf("NewInbound(%q) error = %v, want nil", path, err)
	}
	t.Cleanup(func() {
		// Expiration intentionally lets the server remove these queues.
		if err := inbound.Drop(); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Errorf("Drop(%q) error = %v, want nil or %v", path, err, os.ErrNotExist)
		}
	})
	return inbound
}

func dispatchLivenessRequest(t *testing.T, app *application, ctx context.Context, inbound *ipc.Inbound, opcode protocol.Opcode, payload protocol.Payload) (int, error) {
	t.Helper()
	data, err := protocol.NewData(opcode, protocol.NewClientMetadata(inbound.IPCPath()), payload)
	if err != nil {
		t.Fatalf("NewData(%v) error = %v, want nil", opcode, err)
	}
	return app.dispatch(ctx, lifecycle.GracefulShutdown{}, data)
}

func setupLivenessConsumers(t *testing.T, app *application, ctx context.Context) (*ipc.Inbound, *ipc.Inbound) {
	t.Helper()
	producer := livenessInbox(t, "producer")
	first := livenessInbox(t, "first")
	second := livenessInbox(t, "second")
	requests := []struct {
		inbound *ipc.Inbound
		opcode  protocol.Opcode
		payload protocol.Payload
		reply   protocol.Opcode
	}{
		{producer, protocol.CreateTopic, protocol.NewCreateTopicPayload("events"), protocol.CreateTopicReply},
		{producer, protocol.ProduceMessage, protocol.NewProduceMessagePayload("events", protocol.NewMessage([]byte("first/key"), []byte("value"))), protocol.ProduceMessageReply},
		{first, protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload("first", "events", "first/", nil), protocol.TopicSubscriptionReply},
		{second, protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload("second", "events", "second/", nil), protocol.TopicSubscriptionReply},
	}
	for _, request := range requests {
		if code, err := dispatchLivenessRequest(t, app, ctx, request.inbound, request.opcode, request.payload); code != exitcode.Success || err != nil {
			t.Fatalf("dispatch(%v) during setup = %d, %v, want %d and nil", request.opcode, code, err, exitcode.Success)
		}
		receiveServerReply(t, request.inbound, request.reply)
	}
	synctest.Wait()
	receiveServerReply(t, first, protocol.MessageDelivery)
	return first, second
}

func checkLivenessExpired(t *testing.T, app *application, ctx context.Context, inbound *ipc.Inbound, consumerID string) {
	t.Helper()
	err := app.topicManager.RenewConsumerDeadline(ctx, id.ID(consumerID), inbound.IPCPath())
	if !errors.Is(err, consumer.ErrNotFound) {
		t.Errorf("RenewConsumerDeadline(%q) after expiration error = %v, want %v", consumerID, err, consumer.ErrNotFound)
		return
	}
	data := receiveServerReply(t, inbound, protocol.ServerConsumerDisconnect)
	payload, ok := data.Payload().(*protocol.ServerConsumerDisconnectPayload)
	if !ok || payload.ClientID() != consumerID {
		t.Errorf("expiration notification for %q = %#v, want matching ConsumerDisconnect", consumerID, data.Payload())
	}
}

// TestDispatchRequestsRenewConsumer checks heartbeats and valid ACKs across the original deadline.
func TestDispatchRequestsRenewConsumer(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload protocol.Payload
		reply   protocol.Opcode
	}{
		{"heartbeat", protocol.ConsumerHeartbeat, protocol.NewConsumerHeartbeatPayload("first"), protocol.ConsumerHeartbeatReply},
		{"acknowledgement", protocol.Acknowledgement, protocol.NewAcknowledgementPayload("first", 1), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				app := &application{topicManager: topic.NewManager()}
				first, second := setupLivenessConsumers(t, app, ctx)
				<-time.After(20 * time.Second)
				if code, err := dispatchLivenessRequest(t, app, ctx, first, tt.opcode, tt.payload); code != exitcode.Success || err != nil {
					t.Errorf("dispatch(%v) at 20s = %d, %v, want %d and nil", tt.opcode, code, err, exitcode.Success)
					return
				}
				if tt.opcode != protocol.Acknowledgement {
					receiveServerReply(t, first, tt.reply)
				}
				<-time.After(11 * time.Second)
				synctest.Wait()
				checkLivenessExpired(t, app, ctx, second, "second")
				if err := tryConnect(t, first.IPCPath()); err != nil {
					t.Errorf("NewSender(first IPC) at 31s after %s error = %v, want active until 50s", tt.name, err)
					return
				}
				<-time.After(19 * time.Second)
				synctest.Wait()
				checkLivenessExpired(t, app, ctx, first, "first")
			})
		})
	}
}

// TestDispatchOtherRequestsPreserveExpiration checks that ordinary requests cannot renew a consumer.
func TestDispatchOtherRequestsPreserveExpiration(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload protocol.Payload
		reply   protocol.Opcode
	}{
		{"list", protocol.ListTopic, protocol.NewListTopicPayload(), protocol.ListTopicReply},
		{"create", protocol.CreateTopic, protocol.NewCreateTopicPayload("other"), protocol.CreateTopicReply},
		{"check", protocol.CheckTopic, protocol.NewCheckTopicPayload("events"), protocol.CheckTopicReply},
		{"produce", protocol.ProduceMessage, protocol.NewProduceMessagePayload("events", protocol.NewMessage([]byte("unmatched"), nil)), protocol.ProduceMessageReply},
		{"info about this consumer", protocol.ConsumerInfo, protocol.NewConsumerInfoPayload("first"), protocol.ConsumerInfoReply},
		{"info about another consumer", protocol.ConsumerInfo, protocol.NewConsumerInfoPayload("second"), protocol.ConsumerInfoReply},
		{"subscription rejection", protocol.TopicSubscription, protocol.NewTopicSubscriptionPayload("first", "events", "first/", nil), protocol.ErrorReply},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				app := &application{topicManager: topic.NewManager()}
				first, second := setupLivenessConsumers(t, app, ctx)
				<-time.After(20 * time.Second)
				if code, err := dispatchLivenessRequest(t, app, ctx, first, tt.opcode, tt.payload); code != exitcode.Success || err != nil {
					t.Errorf("dispatch(%v) at 20s = %d, %v, want %d and nil", tt.opcode, code, err, exitcode.Success)
					return
				}
				receiveServerReply(t, first, tt.reply)
				<-time.After(11 * time.Second)
				synctest.Wait()
				checkLivenessExpired(t, app, ctx, first, "first")
				checkLivenessExpired(t, app, ctx, second, "second")
			})
		})
	}
}

// TestDispatchInvalidActivityPreservesExpiration checks invalid ACKs and conflicting identities.
func TestDispatchInvalidActivityPreservesExpiration(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload protocol.Payload
		wantErr error
	}{
		{"incorrect offset", protocol.Acknowledgement, protocol.NewAcknowledgementPayload("first", 2), protocol.ErrInvalidPayload},
		{"unknown heartbeat ID", protocol.ConsumerHeartbeat, protocol.NewConsumerHeartbeatPayload("unknown"), consumer.ErrNotFound},
		{"mismatched heartbeat ID", protocol.ConsumerHeartbeat, protocol.NewConsumerHeartbeatPayload("second"), consumer.ErrNotFound},
		{"mismatched ACK ID", protocol.Acknowledgement, protocol.NewAcknowledgementPayload("second", 1), consumer.ErrNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				app := &application{topicManager: topic.NewManager()}
				first, second := setupLivenessConsumers(t, app, ctx)
				<-time.After(20 * time.Second)
				if code, err := dispatchLivenessRequest(t, app, ctx, first, tt.opcode, tt.payload); code != exitcode.General || !errors.Is(err, tt.wantErr) {
					t.Errorf("dispatch(%v) with %s = %d, %v, want %d and %v", tt.opcode, tt.name, code, err, exitcode.General, tt.wantErr)
				}
				<-time.After(11 * time.Second)
				synctest.Wait()
				checkLivenessExpired(t, app, ctx, first, "first")
				checkLivenessExpired(t, app, ctx, second, "second")
			})
		})
	}
}

// TestDispatchHeartbeatRejectsExpiredConsumer checks the shared validation before replying.
func TestDispatchHeartbeatRejectsExpiredConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		app := &application{topicManager: topic.NewManager()}
		first, second := setupLivenessConsumers(t, app, ctx)
		<-time.After(31 * time.Second)
		synctest.Wait()
		if code, err := dispatchLivenessRequest(t, app, ctx, first, protocol.ConsumerHeartbeat, protocol.NewConsumerHeartbeatPayload("first")); code != exitcode.General || !errors.Is(err, consumer.ErrNotFound) {
			t.Errorf("dispatch(ConsumerHeartbeat, expired consumer) = %d, %v, want %d and %v", code, err, exitcode.General, consumer.ErrNotFound)
		}
		checkLivenessExpired(t, app, ctx, first, "first")
		checkLivenessExpired(t, app, ctx, second, "second")
	})
}

// TestDispatchUnregisteredActivityPreservesExpiration checks ordinary client requests.
func TestDispatchUnregisteredActivityPreservesExpiration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		app := &application{topicManager: topic.NewManager()}
		first, second := setupLivenessConsumers(t, app, ctx)
		ordinary := livenessInbox(t, "ordinary")
		<-time.After(20 * time.Second)
		if code, err := dispatchLivenessRequest(t, app, ctx, ordinary, protocol.ConsumerInfo, protocol.NewConsumerInfoPayload("first")); code != exitcode.Success || err != nil {
			t.Errorf("dispatch(ConsumerInfo, ordinary client) = %d, %v, want %d and nil", code, err, exitcode.Success)
		}
		receiveServerReply(t, ordinary, protocol.ConsumerInfoReply)
		<-time.After(11 * time.Second)
		synctest.Wait()
		checkLivenessExpired(t, app, ctx, first, "first")
		checkLivenessExpired(t, app, ctx, second, "second")
	})
}

// TestListenMalformedActivityPreservesExpiration checks rejection before dispatch.
func TestListenMalformedActivityPreservesExpiration(t *testing.T) {
	tests := []struct {
		name    string
		opcode  protocol.Opcode
		payload map[string]any
		wantErr error
	}{
		{"missing ID", protocol.ConsumerHeartbeat, map[string]any{}, protocol.ErrMissingClientID},
		{"unknown field", protocol.ListTopic, map[string]any{"unexpected": true}, protocol.ErrUnknownField},
		{"unknown opcode", protocol.Opcode(255), map[string]any{}, protocol.ErrUnknownOpcode},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				app := &application{topicManager: topic.NewManager()}
				first, second := setupLivenessConsumers(t, app, ctx)
				decoded := make(chan error, 1)
				inbound, err := ipc.NewInbound(serverIPCPath(os.Getpid()), func(frame []byte) (protocol.Data, error) {
					data, err := protocol.Decode(frame)
					decoded <- err
					return data, err
				})
				if err != nil {
					t.Fatalf("NewInbound(server) error = %v, want nil", err)
				}
				app.inbound = inbound
				t.Cleanup(func() {
					if err := app.drop(); err != nil {
						t.Errorf("drop(server) error = %v, want nil", err)
					}
				})
				frame, err := json.Marshal(map[string]any{
					"opcode": tt.opcode, "emitter": protocol.Client,
					"metadata": map[string]any{"clientIPC": first.IPCPath()}, "payload": tt.payload,
				})
				if err != nil {
					t.Fatalf("Marshal(%s request) error = %v, want nil", tt.name, err)
				}
				<-time.After(20 * time.Second)
				send(t, inbound.IPCPath(), string(frame))
				call := startCall(t, ctx, "listen()", func(ctx context.Context) (int, error) {
					return app.listen(ctx, lifecycle.GracefulShutdown{})
				})
				if err := <-decoded; !errors.Is(err, tt.wantErr) {
					t.Errorf("Decode(%s request) error = %v, want %v", tt.name, err, tt.wantErr)
				}
				call.cancel()
				if res := call.wait(t); res.Code() != exitcode.Success || !errors.Is(res.Err(), context.Canceled) {
					t.Errorf("listen() after %s = %d, %v, want %d and %v", tt.name, res.Code(), res.Err(), exitcode.Success, context.Canceled)
				}
				<-time.After(11 * time.Second)
				synctest.Wait()
				checkLivenessExpired(t, app, ctx, first, "first")
				checkLivenessExpired(t, app, ctx, second, "second")
			})
		})
	}
}
