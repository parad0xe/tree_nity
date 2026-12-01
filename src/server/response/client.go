package response

import (
	"context"
	"errors"
	"time"

	"tree_nity/src/ipc/mqueue"
	"tree_nity/src/ipc/protocol"
)

// TrySendToClient attempts one immediate reply; a full queue matches os.ErrDeadlineExceeded.
// Validation and opening errors return directly; send and close failures also match ErrReply.
func TrySendToClient(ctx context.Context, metadata protocol.ClientMetadata, opcode protocol.Opcode, payload protocol.Payload) error {
	return send(opcode, payload, func(data protocol.Data) error {
		frame, err := protocol.Encode(data)
		if err != nil {
			return err
		}
		sender, err := mqueue.NewSender(metadata.ClientIPC())
		if err != nil {
			return err
		}
		sendErr := ctx.Err()
		if sendErr == nil {
			sendErr = sender.TimedSend(frame, time.Now())
		}
		closeErr := sender.Close()
		if err := errors.Join(sendErr, closeErr); err != nil {
			return errors.Join(ErrReply, err)
		}
		return nil
	})
}

func send(opcode protocol.Opcode, payload protocol.Payload, sendData func(protocol.Data) error) error {
	data, err := protocol.NewData(
		opcode,
		protocol.NewServerMetadata(),
		payload,
	)
	if err != nil {
		return err
	}
	return sendData(data)
}
