package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"tree_nity/src/exitcode"
	"tree_nity/src/ipc"
	"tree_nity/src/ipc/id"
	"tree_nity/src/ipc/protocol"
	"tree_nity/src/lifecycle"
	"tree_nity/src/server/response"
	"tree_nity/src/server/session/topic"
)

const (
	// gracePeriod is the longest the server keeps running after SIGINT or SIGTERM.
	gracePeriod = 5 * time.Second
	// shutdownCleanupReserve leaves time to join IPC operations and workers.
	shutdownCleanupReserve = 500 * time.Millisecond
	// shutdownPollInterval is how often listen checks for a shutdown request.
	shutdownPollInterval = 200 * time.Millisecond
	// replyTimeout bounds request handling and cleanup; replies never wait for queue space.
	replyTimeout = 2 * time.Second
)

// application holds the resources the server owns while it runs.
type application struct {
	inbound      *ipc.Inbound
	topicManager *topic.Manager
}

// newApplication initializes topic state and creates the server queue, named after the process ID.
// The returned error matches os.ErrExist when the queue already exists.
func newApplication() (*application, error) {
	pid := os.Getpid()
	ipcPath := fmt.Sprintf("%s%d", ipc.ServerQueuePrefix, pid)

	app := &application{topicManager: topic.NewManager()}

	inbound, err := ipc.NewInbound(ipcPath, decodeFrame)
	if err != nil {
		return nil, err
	}
	app.inbound = inbound

	return app, nil
}

// run serves requests until shutdown is requested, then for at most gracePeriod.
// Canceling ctx interrupts IPC; receive failures return exitcode.IPC.
func (app *application) run(ctx context.Context, shutdown lifecycle.GracefulShutdown) (code int, err error) {
	if ctx.Err() != nil {
		return exitcode.Success, ctx.Err()
	}

	done := make(chan lifecycle.ExitResult, 1)

	// A shutdown request leaves runCtx active while waiting for pending ACKs.
	runCtx, runCancel := context.WithCancel(ctx)
	defer func() {
		runCancel()
		if waitErr := app.topicManager.Wait(); waitErr != nil {
			err = errors.Join(err, waitErr)
			if code == exitcode.Success {
				code = exitcode.General
			}
		}
	}()

	go func() {
		code, err := app.listen(runCtx, shutdown)
		done <- lifecycle.NewExitResult(code, err)
	}()

	select {
	case res := <-done:
		return res.Code(), res.Err()
	case <-shutdown.Requested():
	}

	select {
	case res := <-done:
		return res.Code(), res.Err()
	case <-time.After(gracePeriod - shutdownCleanupReserve):
	}

	// The inbound must not be dropped while Recv is running.
	runCancel()
	res := <-done
	if errors.Is(res.Err(), context.Canceled) && ctx.Err() == nil {
		return exitcode.Success, nil
	}

	return res.Code(), res.Err()
}

// listen receives requests until the server can stop.
// Invalid frames are logged and, when possible, rejected without waiting.
// Receive failures return exitcode.IPC; canceled handlers retain their dispatch code.
func (app *application) listen(ctx context.Context, shutdown lifecycle.GracefulShutdown) (int, error) {
	for {
		if shutdown.IsRequested() {
			app.topicManager.BeginShutdown()
			if app.readyToFinish() {
				return exitcode.Success, nil
			}
		}

		recvCtx, recvCancel := context.WithTimeout(ctx, shutdownPollInterval)
		data, err := app.inbound.Recv(recvCtx)
		recvCancel()

		if ctx.Err() != nil {
			return exitcode.Success, ctx.Err()
		}
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			if errors.Is(err, ipc.ErrInvalidFrame) {
				logError("server:", err)
				var decodeErr *frameDecodeError
				if errors.As(err, &decodeErr) {
					if !acceptClientIPC(decodeErr.metadata.ClientIPC()) {
						continue
					}
					if replyErr := response.TrySendToClient(ctx, decodeErr.metadata, protocol.ErrorReply,
						protocol.NewErrorReplyPayload(protocol.InvalidRequest, decodeErr.err.Error())); replyErr != nil {
						logError("server:", replyErr)
					}
				}
				continue
			}

			return exitcode.IPC, err
		}

		if code, err := app.dispatch(ctx, shutdown, data); err != nil {
			if ctx.Err() != nil {
				return code, err
			}
			logError("server:", err)
		}
	}
}

// acceptClientIPC logs and rejects paths outside the client queue namespace.
func acceptClientIPC(ipcPath string) bool {
	if strings.HasPrefix(ipcPath, ipc.ClientQueuePrefix) {
		return true
	}
	logError("server: ignoring non-client IPC", ipcPath)
	return false
}

// dispatch routes validated client requests and returns their exit status.
func (app *application) dispatch(ctx context.Context, shutdown lifecycle.GracefulShutdown, data protocol.Data) (int, error) {
	metadata, ok := data.Metadata().(*protocol.ClientMetadata)
	if !ok {
		return exitcode.General, errUnhandledOpcode
	}
	if !acceptClientIPC(metadata.ClientIPC()) {
		return exitcode.Success, nil
	}

	sendCtx, sendCancel := context.WithTimeout(ctx, replyTimeout)
	defer sendCancel()

	var err error
	// Decoding guarantees that the payload type matches the opcode.
	switch payload := data.Payload().(type) {
	case *protocol.ListTopicPayload:
		err = app.topicManager.ListTopics(sendCtx, *metadata, *payload)
	case *protocol.CreateTopicPayload:
		err = app.topicManager.CreateTopic(sendCtx, ctx, shutdown, *metadata, *payload)
	case *protocol.ConsumerInfoPayload:
		err = app.topicManager.ConsumerInfo(sendCtx, *metadata, *payload)
	case *protocol.CheckTopicPayload:
		err = app.topicManager.CheckTopic(sendCtx, *metadata, *payload)
	case *protocol.ProduceMessagePayload:
		err = app.topicManager.ProduceMessage(sendCtx, shutdown, *metadata, *payload)
	case *protocol.TopicSubscriptionPayload:
		err = app.topicManager.NewSubscription(sendCtx, ctx, shutdown, *metadata, *payload)
	case *protocol.AcknowledgementPayload:
		err = app.topicManager.Acknowledgement(sendCtx, *metadata, *payload)
		if err == nil {
			err = app.topicManager.RenewConsumerDeadline(ctx, id.ID(payload.ClientID()), metadata.ClientIPC())
		}
	case *protocol.ConsumerDisconnectPayload:
		err = app.topicManager.ConsumerDisconnect(sendCtx, *metadata, *payload)
	case *protocol.ConsumerHeartbeatPayload:
		err = app.topicManager.RenewConsumerDeadline(ctx, id.ID(payload.ClientID()), metadata.ClientIPC())
		if err == nil {
			err = app.topicManager.ConsumerHeartbeat(sendCtx, *metadata)
		}
	default:
		err = response.TrySendToClient(
			sendCtx,
			*metadata,
			protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.InvalidRequest, errUnhandledOpcode.Error()),
		)
		if err != nil {
			err = errors.Join(errUnhandledOpcode, err)
		}
	}
	if err != nil {
		if errors.Is(err, response.ErrReply) && !errors.Is(err, ipc.ErrInvalidData) {
			return exitcode.IPC, err
		}
		return exitcode.General, err
	}
	return exitcode.Success, nil
}

// readyToFinish reports whether the server can stop cleanly.
func (app *application) readyToFinish() bool {
	return app.topicManager.ReadyToFinish()
}

// drop closes and removes the inbound queue, if it was created. The returned
// error joins the close and unlink errors.
func (app *application) drop() error {
	var err error

	if app.inbound != nil {
		err = errors.Join(err, app.inbound.Drop())
	}

	return err
}

// frameDecodeError preserves reply metadata when Inbound rejects a frame.
type frameDecodeError struct {
	metadata protocol.ClientMetadata
	err      error
}

func (e *frameDecodeError) Error() string {
	return e.err.Error()
}

func (e *frameDecodeError) Unwrap() error {
	return e.err
}

func decodeFrame(frame []byte) (protocol.Data, error) {
	data, err := protocol.Decode(frame)
	if err == nil {
		return data, nil
	}
	var envelope struct {
		Emitter  *protocol.Emitter `json:"emitter"`
		Metadata json.RawMessage   `json:"metadata"`
	}
	if json.Unmarshal(frame, &envelope) != nil || envelope.Emitter == nil || *envelope.Emitter != protocol.Client {
		return data, err
	}
	var metadata struct {
		ClientIPC *string `json:"clientIPC"`
	}
	if json.Unmarshal(envelope.Metadata, &metadata) != nil || metadata.ClientIPC == nil || *metadata.ClientIPC == "" {
		return data, err
	}
	return data, &frameDecodeError{
		metadata: *protocol.NewClientMetadata(*metadata.ClientIPC),
		err:      err,
	}
}
