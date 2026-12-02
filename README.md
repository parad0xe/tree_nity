_This project has been created as part of the 42 curriculum by nlallema, ldecavel._

# Tree_nity

Tree_nity is a message queue system written in Go. A server stores messages in topics, and clients create topics, produce messages and subscribe to them. The server and the clients communicate through POSIX message queues.

## Table of contents

- [Description](#description)
  - [Design choices](#design-choices)
  - [Architecture](#architecture)
  - [IPC Choice](#ipc-choice)
  - [Data Structures](#data-structures)
- [Instructions](#instructions)
  - [Requirements](#requirements)
  - [Build](#build)
  - [Run](#run)
  - [Makefile targets](#makefile-targets)
  - [Testing](#testing)
- [Resources](#resources)
  - [Links](#links)
  - [AI usage](#ai-usage)

## Description

The project has two programs:
- `server` manages the topics, stores the messages and delivers them to the subscribers
- `client` runs one command against a server (`create`, `list`, `produce`, `subscribe` or `info`)

A message has a key and a value. A subscriber reads a topic from an offset, and only receives the messages whose key starts with its prefix. Each delivered message is acknowledged before the next one is sent, and the server records the offset reached by each subscriber.

### Design choices

#### Frames

The server and the clients exchange frames. A frame is one JSON object per queue message, with the emitter, the metadata, the opcode and the payload.
- The emitter is the server or a client, and each emitter has its own opcodes
- The metadata of a client frame holds the name of the client queue. A server frame has no metadata field
- A frame holds at most 4096 bytes, and the key and the value of a message at most 1024 bytes together
- Frames are validated when they are encoded and decoded

#### Timeouts

- A client waits at most 2 seconds for a reply, and at most 2 seconds while the server queue is full
- A subscriber sends a heartbeat after 5 seconds without data from the server, and stops with exit code `3` after 3 unanswered heartbeats
- The server ends a subscription that sent neither heartbeat nor acknowledgement for 30 seconds

#### Shutdown

The server and the clients stop gracefully on `SIGINT`, `SIGTERM`, `SIGHUP` or `SIGPIPE`.

The server:
- answers new topics, messages and subscriptions with a shutdown message
- sends a shutdown message to its subscribers, and waits for the acknowledgement of the messages already sent
- stops after at most 5 seconds and removes its queue

A client disconnects its subscription and removes its queue. A command that does not stop within 4 seconds is canceled.

#### Exit codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | General error (invalid arguments, invalid IPC identifier, connection failure) |
| `2` | Topic error (unknown or duplicate topic, unknown or duplicate client name) |
| `3` | IPC communication error (server disconnected or unresponsive) |

When several errors apply, the code follows the order `1` > `3` > `2`.

### Architecture

#### Routines

- The request goroutine receives the requests from the server queue and handles them one at a time. Replies are not sent when the client queue is full
- Each topic has its own goroutine. It receives the produced messages through an unbuffered channel, stores them in arrival order and indexes them
- Each subscription has two goroutines:
  - the delivery goroutine sends the matching messages one at a time, and waits for the acknowledgement of each one before sending the next
  - the heartbeat goroutine ends the subscription when its deadline expires

The messages of one producer are stored in the order they are produced.

#### Synchronization

- A mutex per topic protects its state (stored messages, tries, subscriptions and their offsets). It is never held while a frame is sent
- Read-write mutexes protect the tables of the topics, the client metadata and the active subscribers. Lookups share the lock, changes take it alone
- The delivery goroutine of a subscription receives the offsets of the new messages from the topic goroutine, and the acknowledged offsets from the request goroutine, through two channels
- A wait group tracks the goroutines of the subscriptions, and a topic waits for them before it stops. The cleanup of a subscription runs only once

### IPC Choice

The project uses POSIX message queues.

| | System V message queues | POSIX message queues | Named pipes |
|---|---|---|---|
| Unit | message | message | byte stream |
| Name | numeric key (`key_t`) | `/name`, listed in `/dev/mqueue` | file in the filesystem |
| Timeout | none, only `IPC_NOWAIT` | `mq_timedsend`, `mq_timedreceive` | with `poll` or `select` |
| Priority | message type (integer) | priority per message | none |
| Removal | `msgctl(IPC_RMID)` | `mq_unlink` | `unlink` |

POSIX message queues were chosen for these properties:
- Each frame is received whole, without delimiter or length prefix
- Timed send and receive implement the deadlines of the client and the server
- Priorities put the shutdown and disconnection messages ahead of the pending deliveries
- The queues are listed in `/dev/mqueue`

#### Bidirectional communication

Each queue is one-way. Each process reads its own queue and writes to the queue of the other:
- The server creates `/operator.server.<pid>` and prints its name
- Each client creates `/operator.client.<pid>` and puts its name in the metadata of every request
- The server opens the client queue for each reply, and keeps it open for the deliveries of a subscription
- Each process removes its own queue when it stops

POSIX queue names only allow one `/`, at the start. The identifiers do not start with `/tmp/` as in the examples of the subject.

#### Kernel limits

- A queue reserves its maximum size (frames × frame size) on the per-user limit `RLIMIT_MSGQUEUE` (819200 bytes by default). Creating a queue beyond this limit fails with `EMFILE`
- `fs.mqueue.msg_max` (10 by default) limits the number of frames per queue
- The server queue holds 10 frames of 4096 bytes, and a client queue 4 frames

### Data Structures

#### Client metadata hashmap

The hashmap is generic and uses open addressing:
- The entries are stored in one array whose size is a power of two. The first index is the hash masked by the size
- On a collision, the next slot depends on the current slot and on the higher bits of the hash
- A removal leaves a tombstone. Searches probe past tombstones, and an insertion reuses the first one found
- The table doubles before its last empty slot is used, and halves below 25% occupancy, without going under 8 slots
- Keys provide their own hash. Client and topic names use 64-bit FNV-1a

It stores:
- the client metadata (topic, offset, prefix and queue name), by client name
- the names of the active subscribers
- the topics, by name
- the subscriptions of each topic, by client name

Lookups by name take constant time on average. The hashmap is not synchronized, and its owners hold their lock around each access.

#### Prefix matching trie

The trie is generic. Each node holds its values and its children, indexed by byte. Keys are compared byte by byte and case-sensitively, and can hold UTF-8 or binary data.

Each topic has two tries:
- The subscriber trie stores each subscriber at the node of its prefix. For a new message, the search walks the path of the key and collects the subscribers stored on it, whose prefix starts the key. The empty prefix is stored at the root and matches every key
- The message trie stores each message offset at the node of its key. For a new subscriber, the search goes to the node of its prefix and collects, in sorted order, the offsets of its subtree from the start offset

Finding the subscribers of a message costs one step per byte of the key, whatever the number of subscriptions. Checking every prefix against the key would cost one comparison per subscription. A removal prunes the branches left without values or children.

## Instructions

### Requirements

- Linux, with POSIX message queues
- Go 1.27
- A C compiler for cgo
- `make`

### Build

```bash
make
```

`make` builds `server` and `client` at the root of the repository.

### Run

Start the server. It prints the `name` of its queue:

```bash
./server
```

Use this `name` with each client command:

| Command | Action | Output |
|---|---|---|
| `./client <ipc> create <topic>` | Create a topic | `topic created` |
| `./client <ipc> list` | List the topics | Comma-separated topic names |
| `./client <ipc> produce <topic> [--raw]` | Send the messages read from stdin | None |
| `./client <ipc> subscribe <topic> <name> [--prefix <prefix>] [--offset <offset>] [--raw]` | Receive the messages of a topic | `subscribed to <topic>`, then the messages |
| `./client <ipc> info <name>` | Show the metadata of a client | JSON object with `client`, `topic`, `offset`, `prefix` and `ipc` |

In text mode, each line is `key:value`. With `--raw`, `produce` reads `[keysize:int32][key][valuesize:int32][value]` records, and `subscribe` writes `[offset:int32][keysize:int32][key][valuesize:int32][value]` records, in little-endian.

Example, with the `name` printed by the server:

```bash
./client /operator.server.1337 create user_events
./client /operator.server.1337 subscribe user_events client0 --prefix user.create &
printf 'user.create:{"user":"reach"}\nuser.update:{"user":"norminet"}\n' | ./client /operator.server.1337 produce user_events
```

The same first message in raw mode, with the key (11 bytes) and the value (16 bytes) each prefixed with its size:

```bash
printf '\x0b\x00\x00\x00user.create\x10\x00\x00\x00{"user":"reach"}' | ./client /operator.server.1337 produce user_events --raw
```

Run the testers of the subject, with `aquarium` and `fish` at the root of the repository:

```bash
make run FISH_COUNT=5
```

### Makefile targets

| Target | Action |
|---|---|
| `all` | Build `server` and `client` |
| `server`, `client` | Build one program |
| `clean` | Remove `server` and `client` |
| `re` | `clean` then `all` |
| `test` | Run all the unit tests with the race detector |
| `run` | Build both programs, then start a server, the `test` topic, an aquarium and `FISH_COUNT` fish (10 by default) |
| `clean-queue` | Remove the `operator.*` queues left in `/dev/mqueue` |

`make clean-queue` also removes the queues of running programs. Run it only when no server or client is running.

### Testing

```bash
make test
```

`make test` runs `go test -race ./...`. The race detector checks the synchronization between goroutines.

Run the static analysis:

```bash
go vet ./...
```

The unit tests cover each part of the project:
- the message queues (creation, capacity, timed send and receive, removal)
- the protocol (encoding and decoding of every frame)
- the client (arguments, commands, exit codes, signals)
- the server (requests, topics, subscriptions, heartbeats, shutdown)
- the hashmap and the trie

Two integration tests build both programs. They check the cleanup of the server queue at startup, and the delivery of messages to subscribers with different prefixes.

The tests use real POSIX message queues. Each test creates its own queues and removes them when it ends.

## Resources

### Links

#### IPC

- https://man7.org/tlpi/download/TLPI-52-POSIX_Message_Queues.pdf
- https://man7.org/linux/man-pages/man7/mq_overview.7.html

#### Go

- https://pkg.go.dev/context
- https://pkg.go.dev/cmd/cgo
- https://zetcode.com/golang/chan-keyword/
- https://pkg.go.dev/flag
- https://pkg.go.dev/testing

#### Data structure:

- https://fr.wikipedia.org/wiki/Trie_(informatique)

#### Hashing

- https://en.wikipedia.org/wiki/Fowler%E2%80%93Noll%E2%80%93Vo_hash_function

#### Signals

- https://man7.org/linux/man-pages/man7/signal.7.html

### AI usage

AI was used to:
- find documentation
- draft the README
- check the code for potential errors
- write and review unit tests
- draft commit messages and pull request descriptions
- help refactor the code

Each output was reviewed and corrected before being kept.
