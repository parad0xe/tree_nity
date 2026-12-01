package topic

import (
	"context"
	"errors"
	"os"
	"sync"

	"tree_nity/src/ipc/id"
	"tree_nity/src/ipc/protocol"
	"tree_nity/src/lifecycle"
	"tree_nity/src/server/response"
	"tree_nity/src/server/session/consumer"
	"tree_nity/src/server/utils/hashmap"
)

// Manager manages topics and handles client requests; it must not be copied.
type Manager struct {
	mu              sync.RWMutex
	consumerManager *consumer.Manager
	topicMap        *hashmap.HashMap[id.ID, *Topic]
	shuttingDown    bool
}

// NewManager initializes topic and consumer state.
func NewManager() *Manager {
	return &Manager{
		consumerManager: consumer.NewManager(),
		topicMap:        hashmap.NewHashMap[id.ID, *Topic](),
	}
}

// BeginShutdown rejects new topic creation while accepted requests finish.
func (m *Manager) BeginShutdown() {
	m.mu.Lock()
	m.shuttingDown = true
	m.mu.Unlock()
}

// Wait joins topic routines and their workers after shutdown or context cancellation.
func (m *Manager) Wait() error {
	m.mu.RLock()
	topics, err := m.topicMap.Values()
	m.mu.RUnlock()
	if err != nil {
		return err
	}
	for _, target := range topics {
		<-target.done
		if target.runErr != nil && !errors.Is(target.runErr, context.Canceled) {
			err = errors.Join(err, target.runErr)
		}
	}
	return err
}

// ReadyToFinish reports whether all topic routines and consumer workers have stopped.
func (m *Manager) ReadyToFinish() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	topics, err := m.topicMap.Values()
	if err != nil {
		return false
	}
	for _, target := range topics {
		if !target.readyToFinish() {
			return false
		}
	}
	return true
}

// RenewConsumerDeadline finds an active consumer and postpones its expiration.
// The ID and IPC path must match; expired sessions cannot renew.
func (m *Manager) RenewConsumerDeadline(ctx context.Context, consumerID id.ID, ipcPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if consumerID == "" {
		return consumer.ErrNotFound
	}
	c, err := m.consumerManager.GetConsumer(consumerID)
	if err != nil {
		return err
	}
	m.mu.RLock()
	target, exists := m.topicMap.Get(id.ID(c.Info.Topic()))
	m.mu.RUnlock()
	if !exists {
		return consumer.ErrNotFound
	}
	target.mu.Lock()
	defer target.mu.Unlock()
	return target.renewConsumerDeadline(ctx, consumerID, ipcPath)
}

// ListTopics replies with topic names in unspecified order and returns internal or IPC errors.
// ctx bounds reply delivery and must be non-nil.
func (m *Manager) ListTopics(ctx context.Context, metadata protocol.ClientMetadata, payload protocol.ListTopicPayload) error {
	m.mu.RLock()
	topicIDs, err := m.topicMap.Keys()
	m.mu.RUnlock()

	if err != nil {
		return err
	}

	topics := make([]string, len(topicIDs))
	for i, topicID := range topicIDs {
		topics[i] = string(topicID)
	}

	return response.TrySendToClient(
		ctx,
		metadata,
		protocol.ListTopicReply,
		protocol.NewListTopicReplyPayload(topics),
	)
}

// CreateTopic replies with creation or rejection status and returns internal or IPC errors.
// ctx bounds the reply; topicCtx must cover the topic's lifetime. Both must be non-nil.
func (m *Manager) CreateTopic(ctx, topicCtx context.Context, shutdown lifecycle.GracefulShutdown, metadata protocol.ClientMetadata, payload protocol.CreateTopicPayload) error {
	if shutdown.IsRequested() {
		return response.TrySendToClient(ctx, metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload())
	}

	topicID := id.ID(payload.Topic())
	if err := topicID.Validate(); err != nil {
		return response.TrySendToClient(
			ctx,
			metadata,
			protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.InvalidRequest, err.Error()),
		)
	}

	topicCtx, cancel := context.WithCancel(topicCtx)
	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		cancel()
		return response.TrySendToClient(ctx, metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload())
	}
	target := NewTopic(topicCtx, shutdown)
	err := m.topicMap.Insert(topicID, target)
	m.mu.Unlock()
	defer func() {
		// A registered topic follows its parent context; failed insertions roll back.
		if err != nil {
			cancel()
			<-target.done
		}
	}()

	if err != nil {
		if errors.Is(err, hashmap.ErrKeyExists) {
			return response.TrySendToClient(
				ctx,
				metadata,
				protocol.ErrorReply,
				protocol.NewErrorReplyPayload(protocol.TopicExists, "topic already exists"),
			)
		}
		return err
	}

	return response.TrySendToClient(
		ctx,
		metadata,
		protocol.CreateTopicReply,
		protocol.NewCreateTopicReplyPayload(),
	)
}

// ConsumerInfo replies with saved subscriber metadata; ctx bounds reply delivery.
func (m *Manager) ConsumerInfo(ctx context.Context, metadata protocol.ClientMetadata, payload protocol.ConsumerInfoPayload) error {
	c, err := m.consumerManager.GetConsumer(id.ID(payload.ID()))
	if errors.Is(err, consumer.ErrNotFound) {
		return response.TrySendToClient(ctx, metadata, protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.ClientNotFound, err.Error()))
	}
	if err != nil {
		return err
	}

	info := c.Info
	return response.TrySendToClient(ctx, metadata, protocol.ConsumerInfoReply,
		protocol.NewConsumerInfoReplyPayload(string(info.ID()), info.Topic(), info.Offset(), info.Prefix(), info.IPCPath()))
}

// NewSubscription attaches and confirms a consumer unless shutdown is requested.
// ctx bounds the reply; consumerCtx covers the subscription's lifetime.
func (m *Manager) NewSubscription(ctx, consumerCtx context.Context, shutdown lifecycle.GracefulShutdown, metadata protocol.ClientMetadata, payload protocol.TopicSubscriptionPayload) error {
	if shutdown.IsRequested() {
		return response.TrySendToClient(ctx, metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload())
	}

	m.mu.RLock()
	shuttingDown := m.shuttingDown
	target, exists := m.topicMap.Get(id.ID(payload.Topic()))
	m.mu.RUnlock()
	if shuttingDown {
		return response.TrySendToClient(ctx, metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload())
	}
	if !exists {
		return response.TrySendToClient(ctx, metadata, protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.TopicNotFound, "topic does not exist"))
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	c, previous, err := m.consumerManager.Subscribe(consumerCtx, id.ID(payload.ClientID()),
		payload.Topic(), payload.Offset(), payload.Prefix(), metadata.ClientIPC())
	if errors.Is(err, consumer.ErrAlreadyConnected) {
		return response.TrySendToClient(ctx, metadata, protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.ClientNameTaken, err.Error()))
	}
	if err != nil {
		return err
	}

	setupDone := make(chan struct{})
	defer close(setupDone)
	confirmed := make(chan struct{})

	onStop := func() {
		<-setupDone
		_ = m.consumerManager.DisconnectConsumer(c)
	}

	rollback := func(err error) error {
		err = errors.Join(err, target.RemoveConsumer(c))
		if previous == nil {
			err = errors.Join(err, m.consumerManager.RemoveConsumer(c.Info.ID()))
		} else {
			topic, offset, prefix, ipcPath := previous.Topic(), previous.Offset(), previous.Prefix(), previous.IPCPath()
			err = errors.Join(err, m.consumerManager.UpdateInfo(c.Info.ID(), &topic, &offset, &prefix, &ipcPath))
		}
		return errors.Join(err, m.consumerManager.DisconnectConsumer(c))
	}

	onAck := func(offset uint32) error {
		return m.consumerManager.UpdateInfo(c.Info.ID(), nil, &offset, nil, nil)
	}
	if err := target.upsertConsumer(consumerCtx, c, confirmed, onStop, onAck); err != nil {
		return rollback(err)
	}
	if err := response.TrySendToClient(ctx, metadata, protocol.TopicSubscriptionReply,
		protocol.NewTopicSubscriptionReplyPayload()); err != nil {
		return rollback(err)
	}
	close(confirmed)

	return nil
}

// Acknowledgement commits the expected offset without sending a reply.
func (m *Manager) Acknowledgement(ctx context.Context, metadata protocol.ClientMetadata, payload protocol.AcknowledgementPayload) error {
	c, err := m.consumerManager.GetConsumer(id.ID(payload.ClientID()))
	if err != nil {
		return err
	}
	m.mu.RLock()
	target, exists := m.topicMap.Get(id.ID(c.Info.Topic()))
	m.mu.RUnlock()
	if !exists {
		return consumer.ErrNotFound
	}
	return target.acknowledge(ctx, c.Info.ID(), metadata.ClientIPC(), payload.Offset())
}

// ConsumerDisconnect stops the matching subscription without sending a reply.
// On success it returns after cleanup and ID release; saved metadata and the client queue remain.
// ctx bounds the wait for worker cleanup.
func (m *Manager) ConsumerDisconnect(ctx context.Context, metadata protocol.ClientMetadata, payload protocol.ConsumerDisconnectPayload) error {
	c, err := m.consumerManager.GetConsumer(id.ID(payload.ClientID()))
	if err != nil {
		return err
	}
	m.mu.RLock()
	target, exists := m.topicMap.Get(id.ID(c.Info.Topic()))
	m.mu.RUnlock()
	if !exists {
		return consumer.ErrNotFound
	}
	return target.disconnect(ctx, c.Info.ID(), metadata.ClientIPC())
}

// ConsumerHeartbeat attempts an immediate reply after dispatch validates the session.
// A full client queue silently drops the heartbeat reply.
func (m *Manager) ConsumerHeartbeat(ctx context.Context, metadata protocol.ClientMetadata) error {
	err := response.TrySendToClient(ctx, metadata, protocol.ConsumerHeartbeatReply, protocol.NewConsumerHeartbeatReplyPayload())
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return nil
	}
	return err
}

// CheckTopic replies with existence or rejection status; ctx bounds delivery.
func (m *Manager) CheckTopic(ctx context.Context, metadata protocol.ClientMetadata, payload protocol.CheckTopicPayload) error {
	topicID := id.ID(payload.Topic())
	if err := topicID.Validate(); err != nil {
		return response.TrySendToClient(
			ctx,
			metadata,
			protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.InvalidRequest, err.Error()),
		)
	}

	m.mu.RLock()
	_, exists := m.topicMap.Get(topicID)
	m.mu.RUnlock()

	if !exists {
		return response.TrySendToClient(
			ctx,
			metadata,
			protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.TopicNotFound, "topic does not exist"),
		)
	}

	return response.TrySendToClient(
		ctx,
		metadata,
		protocol.CheckTopicReply,
		protocol.NewCheckTopicReplyPayload(),
	)
}

// ProduceMessage forwards a decoded message and replies with acceptance or rejection.
// ctx bounds forwarding and reply delivery; internal or IPC errors are returned.
func (m *Manager) ProduceMessage(ctx context.Context, shutdown lifecycle.GracefulShutdown, metadata protocol.ClientMetadata, payload protocol.ProduceMessagePayload) error {
	if shutdown.IsRequested() {
		return response.TrySendToClient(ctx, metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload())
	}

	topicID := id.ID(payload.Topic())
	message := payload.Message()
	if err := topicID.Validate(); err != nil {
		return response.TrySendToClient(
			ctx,
			metadata,
			protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.InvalidRequest, err.Error()),
		)
	}

	m.mu.RLock()
	shuttingDown := m.shuttingDown
	topic, exists := m.topicMap.Get(topicID)
	m.mu.RUnlock()
	if shuttingDown {
		return response.TrySendToClient(ctx, metadata, protocol.ServerShutdown, protocol.NewServerShutdownPayload())
	}
	if !exists {
		return response.TrySendToClient(
			ctx,
			metadata,
			protocol.ErrorReply,
			protocol.NewErrorReplyPayload(protocol.TopicNotFound, "topic does not exist"),
		)
	}

	if err := topic.ProduceMessage(ctx, message); err != nil {
		return err
	}
	return response.TrySendToClient(
		ctx,
		metadata,
		protocol.ProduceMessageReply,
		protocol.NewProduceMessageReplyPayload(),
	)
}
