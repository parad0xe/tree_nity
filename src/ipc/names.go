package ipc

const (
	// ClientQueuePrefix identifies client endpoints accepted by the server.
	// Other paths are logged and ignored without a reply.
	ClientQueuePrefix = "/operator.client."
	// ServerQueuePrefix identifies queues owned by servers.
	ServerQueuePrefix = "/operator.server."
)
