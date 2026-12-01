package response

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"tree_nity/src/ipc"
	"tree_nity/src/ipc/mqueue"
	"tree_nity/src/ipc/protocol"
)

func testIPCPath(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("/server-response.%d.%s", os.Getpid(), strings.ReplaceAll(t.Name(), "/", "."))
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newTestInbound(t *testing.T, ipcPath string, decode ipc.DecodeFunc) *ipc.Inbound {
	t.Helper()
	inbound, err := ipc.NewInbound(ipcPath, decode)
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

func fillInbound(t *testing.T, inbound *ipc.Inbound) {
	t.Helper()
	sender, err := mqueue.NewSender(inbound.IPCPath())
	if err != nil {
		t.Fatalf("NewSender(%q) error = %v, want nil", inbound.IPCPath(), err)
	}
	t.Cleanup(func() {
		if err := sender.Close(); err != nil {
			t.Errorf("Close(%q) error = %v, want nil", inbound.IPCPath(), err)
		}
	})
	frame := []byte("frame")
	for {
		err := sender.TimedSend(frame, time.Now())
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return
		}
		if err != nil {
			t.Fatalf("TimedSend(%q) to %q error = %v, want nil or %v", frame, inbound.IPCPath(), err, os.ErrDeadlineExceeded)
		}
	}
}

// TestTrySendToClientSendsCreateReply checks the envelope and payload delivered to the client.
func TestTrySendToClientSendsCreateReply(t *testing.T) {
	ctx := testContext(t)
	inbound := newTestInbound(t, testIPCPath(t), protocol.Decode)
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	if err := TrySendToClient(ctx, metadata, protocol.CreateTopicReply, protocol.NewCreateTopicReplyPayload()); err != nil {
		t.Errorf("TrySendToClient(%q, CreateTopicReply) error = %v, want nil", inbound.IPCPath(), err)
		return
	}
	data, err := inbound.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv(%q) after TrySendToClient(CreateTopicReply) error = %v, want nil", inbound.IPCPath(), err)
	}
	if data.Emitter() != protocol.Server || data.Opcode() != protocol.CreateTopicReply {
		t.Errorf("TrySendToClient(%q, CreateTopicReply) envelope = emitter %v, opcode %v, want %v and %v", inbound.IPCPath(), data.Emitter(), data.Opcode(), protocol.Server, protocol.CreateTopicReply)
	}
	if _, ok := data.Metadata().(*protocol.ServerMetadata); !ok {
		t.Errorf("TrySendToClient(%q, CreateTopicReply) metadata = %T, want *protocol.ServerMetadata", inbound.IPCPath(), data.Metadata())
	}
	if _, ok := data.Payload().(*protocol.CreateTopicReplyPayload); !ok {
		t.Errorf("TrySendToClient(%q, CreateTopicReply) payload = %T, want *protocol.CreateTopicReplyPayload", inbound.IPCPath(), data.Payload())
	}
}

// TestTrySendToClientRejectsInvalidPayloads checks validation before opening a client queue.
func TestTrySendToClientRejectsInvalidPayloads(t *testing.T) {
	metadata := *protocol.NewClientMetadata("/missing")
	err := TrySendToClient(testContext(t), metadata, protocol.CreateTopicReply, nil)
	if !errors.Is(err, protocol.ErrMissingPayload) {
		t.Errorf("TrySendToClient(CreateTopicReply, nil) error = %v, want %v", err, protocol.ErrMissingPayload)
	}
	if errors.Is(err, ErrReply) {
		t.Errorf("TrySendToClient(CreateTopicReply, nil) error = %v, want a validation error without %v", err, ErrReply)
	}
}

// TestTrySendToClientPropagatesQueueErrors checks that connection failures remain distinct from sends.
func TestTrySendToClientPropagatesQueueErrors(t *testing.T) {
	tests := []struct {
		name    string
		ipcPath string
		wantErr error
	}{
		{name: "invalid name", ipcPath: "/invalid/queue", wantErr: mqueue.ErrInvalidName},
		{name: "missing queue", ipcPath: testIPCPath(t), wantErr: os.ErrNotExist},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metadata := *protocol.NewClientMetadata(tt.ipcPath)
			err := TrySendToClient(testContext(t), metadata, protocol.CreateTopicReply, protocol.NewCreateTopicReplyPayload())
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("TrySendToClient(%q, CreateTopicReply) error = %v, want %v", tt.ipcPath, err, tt.wantErr)
			}
			if errors.Is(err, ErrReply) {
				t.Errorf("TrySendToClient(%q, CreateTopicReply) error = %v, want a connection error without %v", tt.ipcPath, err, ErrReply)
			}
		})
	}
}

// TestTrySendToClientPropagatesStoppedContexts checks cancellation and deadline identities.
func TestTrySendToClientPropagatesStoppedContexts(t *testing.T) {
	inbound := newTestInbound(t, testIPCPath(t), protocol.Decode)
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, expireCancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer expireCancel()
	tests := []struct {
		name    string
		ctx     context.Context
		wantErr error
	}{
		{name: "canceled", ctx: canceled, wantErr: context.Canceled},
		{name: "expired", ctx: expired, wantErr: context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := TrySendToClient(tt.ctx, metadata, protocol.CreateTopicReply, protocol.NewCreateTopicReplyPayload())
			if !errors.Is(err, tt.wantErr) || !errors.Is(err, ErrReply) {
				t.Errorf("TrySendToClient(CreateTopicReply) with %s context error = %v, want %v and %v", tt.name, err, tt.wantErr, ErrReply)
			}
		})
	}
}

// TestTrySendToClientRejectsFullCreateReplyQueue checks immediate failure before the caller deadline.
func TestTrySendToClientRejectsFullCreateReplyQueue(t *testing.T) {
	inbound := newTestInbound(t, testIPCPath(t), protocol.Decode)
	fillInbound(t, inbound)
	ctx, cancel := context.WithTimeout(testContext(t), time.Second)
	defer cancel()
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	err := TrySendToClient(ctx, metadata, protocol.CreateTopicReply, protocol.NewCreateTopicReplyPayload())
	if !errors.Is(err, os.ErrDeadlineExceeded) || !errors.Is(err, ErrReply) {
		t.Errorf("TrySendToClient(%q, CreateTopicReply) with a full queue error = %v, want %v and %v", inbound.IPCPath(), err, os.ErrDeadlineExceeded, ErrReply)
	}
	if err := ctx.Err(); err != nil {
		t.Errorf("caller context after TrySendToClient(CreateTopicReply) error = %v, want nil", err)
	}
}

// TestTrySendToClientPropagatesSendErrors checks oversized frames after a queue has been opened.
func TestTrySendToClientPropagatesSendErrors(t *testing.T) {
	inbound := newTestInbound(t, testIPCPath(t), protocol.Decode)
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	topics := make([]string, 1024)
	for i := range topics {
		topics[i] = "events"
	}
	err := TrySendToClient(testContext(t), metadata, protocol.ListTopicReply, protocol.NewListTopicReplyPayload(topics))
	if !errors.Is(err, mqueue.ErrFrameTooLarge) || !errors.Is(err, ErrReply) {
		t.Errorf("TrySendToClient(ListTopicReply, %d topics) error = %v, want %v and %v", len(topics), err, mqueue.ErrFrameTooLarge, ErrReply)
	}
}

// TestTrySendToClientSendsServerFrame checks that an available queue receives the reply.
func TestTrySendToClientSendsServerFrame(t *testing.T) {
	ctx := testContext(t)
	inbound := newTestInbound(t, testIPCPath(t), protocol.Decode)
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	if err := TrySendToClient(ctx, metadata, protocol.ConsumerHeartbeatReply, protocol.NewConsumerHeartbeatReplyPayload()); err != nil {
		t.Fatalf("TrySendToClient(%q, ConsumerHeartbeatReply) error = %v, want nil", inbound.IPCPath(), err)
	}
	data, err := inbound.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv(%q) after TrySendToClient error = %v, want nil", inbound.IPCPath(), err)
	}
	if data.Emitter() != protocol.Server || data.Opcode() != protocol.ConsumerHeartbeatReply {
		t.Errorf("TrySendToClient envelope = emitter %v, opcode %v, want %v and %v", data.Emitter(), data.Opcode(), protocol.Server, protocol.ConsumerHeartbeatReply)
	}
	if _, ok := data.Metadata().(*protocol.ServerMetadata); !ok {
		t.Errorf("TrySendToClient metadata = %T, want *protocol.ServerMetadata", data.Metadata())
	}
	if _, ok := data.Payload().(*protocol.ConsumerHeartbeatReplyPayload); !ok {
		t.Errorf("TrySendToClient payload = %T, want *protocol.ConsumerHeartbeatReplyPayload", data.Payload())
	}
}

// TestTrySendToClientDropsFullQueue checks completion before the caller's deadline.
func TestTrySendToClientDropsFullQueue(t *testing.T) {
	inbound := newTestInbound(t, testIPCPath(t), protocol.Decode)
	fillInbound(t, inbound)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	metadata := *protocol.NewClientMetadata(inbound.IPCPath())
	if err := TrySendToClient(ctx, metadata, protocol.ConsumerHeartbeatReply, protocol.NewConsumerHeartbeatReplyPayload()); !errors.Is(err, os.ErrDeadlineExceeded) || !errors.Is(err, ErrReply) {
		t.Errorf("TrySendToClient(%q) with a full queue error = %v, want %v and %v", inbound.IPCPath(), err, os.ErrDeadlineExceeded, ErrReply)
	}
	if err := ctx.Err(); err != nil {
		t.Errorf("caller context after TrySendToClient on a full queue error = %v, want nil", err)
	}
}

// TestTrySendToClientPropagatesErrors checks failures other than queue capacity.
func TestTrySendToClientPropagatesErrors(t *testing.T) {
	topics := make([]string, 1024)
	for i := range topics {
		topics[i] = "events"
	}
	tests := []struct {
		name      string
		ipcPath   string
		opcode    protocol.Opcode
		payload   protocol.Payload
		canceled  bool
		expired   bool
		wantErr   error
		wantReply bool
	}{
		{name: "invalid payload", ipcPath: "/missing", opcode: protocol.ConsumerHeartbeatReply, wantErr: protocol.ErrMissingPayload},
		{name: "invalid queue", ipcPath: "/invalid/queue", opcode: protocol.ConsumerHeartbeatReply, payload: protocol.NewConsumerHeartbeatReplyPayload(), wantErr: mqueue.ErrInvalidName},
		{name: "missing queue", ipcPath: testIPCPath(t) + ".missing", opcode: protocol.ConsumerHeartbeatReply, payload: protocol.NewConsumerHeartbeatReplyPayload(), wantErr: os.ErrNotExist},
		{name: "canceled context", opcode: protocol.ConsumerHeartbeatReply, payload: protocol.NewConsumerHeartbeatReplyPayload(), canceled: true, wantErr: context.Canceled, wantReply: true},
		{name: "expired context", opcode: protocol.ConsumerHeartbeatReply, payload: protocol.NewConsumerHeartbeatReplyPayload(), expired: true, wantErr: context.DeadlineExceeded, wantReply: true},
		{name: "oversized frame", opcode: protocol.ListTopicReply, payload: protocol.NewListTopicReplyPayload(topics), wantErr: mqueue.ErrFrameTooLarge, wantReply: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := tt.ipcPath
			if path == "" {
				path = newTestInbound(t, testIPCPath(t), protocol.Decode).IPCPath()
			}
			ctx := testContext(t)
			if tt.canceled {
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			} else if tt.expired {
				expired, cancel := context.WithDeadline(ctx, time.Unix(0, 0))
				defer cancel()
				ctx = expired
			}
			err := TrySendToClient(ctx, *protocol.NewClientMetadata(path), tt.opcode, tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("TrySendToClient(%q, %v) with %s error = %v, want %v", path, tt.opcode, tt.name, err, tt.wantErr)
			}
			if got := errors.Is(err, ErrReply); got != tt.wantReply {
				t.Errorf("TrySendToClient(%q) with %s matches ErrReply = %t, want %t", path, tt.name, got, tt.wantReply)
			}
		})
	}
}
