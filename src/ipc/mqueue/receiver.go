package mqueue

import (
	"fmt"
	"time"
)

// Receiver owns a POSIX message queue and receives the frames sent to it.
type Receiver struct {
	queue *queue
}

// NewReceiver creates the queue name and opens it to receive frames. The
// returned error matches os.ErrExist when the queue already exists.
func NewReceiver(name string) (*Receiver, error) {
	return NewReceiverWithCapacity(name, maxFrame)
}

// NewReceiverWithCapacity is NewReceiver for a queue holding at most capacity
// frames. The returned error also matches ErrInvalidCapacity when capacity is
// below 1 or above the default capacity.
func NewReceiverWithCapacity(name string, capacity int) (*Receiver, error) {
	if capacity < 1 || capacity > maxFrame {
		return nil, fmt.Errorf("%w: %d, want 1 to %d", ErrInvalidCapacity, capacity, maxFrame)
	}

	q, err := createMqueue(name, capacity)
	if err != nil {
		return nil, err
	}

	return &Receiver{
		queue: q,
	}, nil
}

// Recv blocks until a frame is available and returns its content.
func (r *Receiver) Recv() ([]byte, error) {
	return r.queue.recv()
}

// TimedRecv waits until deadline for a frame and returns its content. A past
// deadline only returns a frame already waiting. The zero time is not a valid
// deadline. The returned error matches os.ErrDeadlineExceeded when no frame
// arrives in time.
func (r *Receiver) TimedRecv(deadline time.Time) ([]byte, error) {
	return r.queue.timedRecv(deadline)
}

// Unlink removes the queue from the system without closing it. The queue keeps
// working until it is closed.
func (r *Receiver) Unlink() error {
	return r.queue.unlink()
}

// Drop closes the queue and removes it from the system, unless Unlink already
// removed it.
func (r *Receiver) Drop() error {
	return r.queue.drop()
}
