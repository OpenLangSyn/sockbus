# SockBus Specification v2.0.0

**Author:** Are Bjørby <are.bjorby@langsyn.org>
**Date:** 2026-03-16
**Language:** C++17
**License:** MIT

---

## 1. Overview

SockBus is a TCP socket IPC library. It provides a broker-based broadcast bus with
length-prefixed framing over TCP. Bytes in, bytes out, broadcast to all readers
including sender. Completely dumb — no routing, no parsing, no protocol logic.

**Design principles:**
- Completely dumb. Raw byte transport only.
- Broker per bus. Each bus runs a listener thread accepting TCP connections.
- Broadcast semantics. All readers (including the writer) receive every write.
- Lossy for slow readers — frames dropped, not buffered.
- Thread-safe client handles via per-handle mutex.
- Length-prefixed framing preserves message boundaries.

---

## 2. Architecture

### 2.1 Broker Model

Each `sockbus_create()` spawns a broker thread that:
1. Binds and listens on the resolved `host:port`.
2. Accepts client connections (up to `SOCKBUS_MAX_READERS`).
3. Receives framed messages from any client.
4. Broadcasts each received frame to all connected clients (including the sender).
5. Drops slow readers that cannot accept a frame without blocking.

Brokers are stored in a process-global registry (`g_brokers[]`, max 16). The registry
is protected by a global mutex.

### 2.2 Client Handle

Each `sockbus_open()` returns a heap-allocated `sockbus_t` handle containing:
- TCP socket file descriptor
- Receive buffer (default 64 KB)
- Per-handle mutex protecting receive state
- Bus name and debug label

### 2.3 Wire Frame

```
┌──────────────────────────┬─────────────────────┐
│ 4 bytes: payload length  │ payload (N bytes)    │
│ (uint32_t, network order)│                      │
└──────────────────────────┴─────────────────────┘
```

Each write produces exactly one frame. Each read returns exactly one frame's payload.
The 4-byte header preserves message boundaries over the TCP byte stream.

### 2.4 Name Resolution

Bus names are resolved in two ways:

1. **Literal:** If the name contains `:`, it is parsed directly as `host:port`.
2. **Symbolic:** Otherwise, the name is looked up in a config file:
   - `$SOCKBUS_CONF` environment variable, or
   - `/etc/sockbus/buses.conf` (default)
   - Format: `name host:port` (one per line, `#` comments, blank lines OK)

---

## 3. Constants

| Constant | Value | Description |
|----------|-------|-------------|
| SOCKBUS_DEFAULT_SIZE | 65536 (64 KB) | Default per-client recv buffer capacity |
| SOCKBUS_MAX_NAME | 256 | Maximum bus name length (bytes) |
| SOCKBUS_MAX_READERS | 32 | Maximum concurrent clients per broker |
| SOCKBUS_READER_NAME_LEN | 32 | Maximum reader debug label length |
| SOCKBUS_MAX_MSG_SIZE | 65532 (64 KB - 4) | Maximum payload (recv buffer minus frame header) |
| MAX_BROKERS | 16 | Maximum broker threads per process |
| FRAME_HDR_SIZE | 4 | Wire frame header size (bytes) |

---

## 4. Data Structures

### 4.1 sockbus_t (Client Handle)

Per-connection handle returned by `sockbus_open()`. Heap-allocated, freed by
`sockbus_close()`.

| Field | Type | Description |
|-------|------|-------------|
| name | char[256] | Bus name |
| fd | int | TCP socket file descriptor |
| reader_name | char[32] | Debug label |
| lock | pthread_mutex_t | Protects recv state |
| recv_buf | uint8_t* | Receive buffer (heap) |
| recv_len | size_t | Bytes currently in buffer |
| recv_cap | size_t | Buffer capacity |

### 4.2 broker_t (Internal)

Per-bus broker state. Stored in process-global `g_brokers[]` array.

| Field | Type | Description |
|-------|------|-------------|
| name | char[256] | Bus name |
| listen_fd | int | TCP listener socket |
| thread | pthread_t | Broker thread handle |
| running | atomic_int | Shutdown flag (C11 atomic) |
| pipe_fd | int[2] | Shutdown signal pipe |
| buf_size | size_t | Per-client recv buffer size |
| fds | int[32] | Client socket array |
| recv_bufs | uint8_t*[32] | Per-client receive buffers |
| recv_lens | size_t[32] | Per-client buffer fill levels |
| recv_caps | size_t[32] | Per-client buffer capacities |
| count | int | Active client count |
| lock | pthread_mutex_t | Protects client arrays |

---

## 5. Broker Loop

The broker runs in a dedicated thread, using `poll()` with 100ms timeout:

1. **Poll** on: shutdown pipe, listener socket, all client sockets.
2. **Shutdown:** If the pipe is readable, exit the loop.
3. **Accept:** New connections added to client arrays. `TCP_NODELAY` set.
   If at capacity (`SOCKBUS_MAX_READERS`), new connections are immediately closed.
4. **Receive:** Read available data from each ready client into its recv buffer.
   Clients that return 0 or error are marked dead.
5. **Extract & Broadcast:** For each client with buffered data, extract complete frames.
   Each frame is broadcast to ALL clients (including sender) via `MSG_DONTWAIT | MSG_NOSIGNAL`.
   - `EAGAIN`/`EWOULDBLOCK`: frame dropped for that reader (lossy).
   - Partial send: reader marked dead (stream corrupted).
6. **Cleanup:** Dead clients removed in reverse index order (stable indices).
7. **Exit cleanup:** All remaining client sockets closed, buffers freed.

---

## 6. API Reference

### 6.1 sockbus_create

```c
int sockbus_create(const char *name, size_t size);
```

Start a new broker (TCP listener thread) for the named bus.

| Parameter | Description |
|-----------|-------------|
| name | Bus name or literal `host:port` |
| size | Per-client recv buffer size (0 = SOCKBUS_DEFAULT_SIZE) |

**Returns:** 0 on success, -1 on error (`errno` set).

**Errors:**
- `EINVAL` — NULL name or invalid address
- `EEXIST` — broker already registered for this name
- `ENOMEM` — MAX_BROKERS limit reached

### 6.2 sockbus_open

```c
sockbus_t *sockbus_open(const char *name);
```

Connect to an existing bus broker.

| Parameter | Description |
|-----------|-------------|
| name | Bus name or literal `host:port` |

**Returns:** Handle pointer on success, NULL on error (`errno` set).

### 6.3 sockbus_write

```c
ssize_t sockbus_write(sockbus_t *bus, const void *data, size_t len);
```

Write a framed message to the bus. Broadcast to all connected peers.

| Parameter | Description |
|-----------|-------------|
| bus | Handle from `sockbus_open()` |
| data | Source buffer |
| len | Payload size in bytes |

**Returns:** `len` on success, -1 on error (`errno` set).
`EMSGSIZE` if `len > SOCKBUS_MAX_MSG_SIZE`.

### 6.4 sockbus_read

```c
ssize_t sockbus_read(sockbus_t *bus, void *buffer, size_t len);
```

Non-blocking read. Returns one complete message per call.

| Parameter | Description |
|-----------|-------------|
| bus | Handle |
| buffer | Destination buffer |
| len | Maximum bytes to read |

**Returns:** Bytes read, 0 if no complete message available, -1 on error.
`ECONNRESET` if the broker closed the connection.

### 6.5 sockbus_read_wait

```c
ssize_t sockbus_read_wait(sockbus_t *bus, void *buffer, size_t len, int timeout_ms);
```

Blocking read with timeout. Uses `poll()` to wait for data.

| Parameter | Description |
|-----------|-------------|
| bus | Handle |
| buffer | Destination buffer |
| len | Maximum bytes to read |
| timeout_ms | -1 = block forever, 0 = poll (same as `sockbus_read`), >0 = ms |

**Returns:** Bytes read, 0 on timeout with no data, -1 on error.

### 6.6 sockbus_close

```c
int sockbus_close(sockbus_t *bus);
```

Disconnect from bus. Closes socket, frees buffer and handle.

**Returns:** 0 on success, -1 on error.

### 6.7 sockbus_destroy

```c
int sockbus_destroy(const char *name);
```

Stop broker, close listener, disconnect all clients, remove from registry.
Signals the broker thread via shutdown pipe and joins it.

**Returns:** 0 on success, -1 on error. `ENOENT` if no broker for name.

### 6.8 sockbus_set_reader_name

```c
void sockbus_set_reader_name(sockbus_t *bus, const char *name);
```

Set a human-readable debug label for this connection. Truncated to
`SOCKBUS_READER_NAME_LEN - 1` (31 chars).

---

## 7. Error Handling

All functions that can fail set `errno` and return -1 (or NULL for `sockbus_open`).

| errno | Condition |
|-------|-----------|
| EINVAL | NULL name/bus/data/buffer, invalid address format |
| EEXIST | Broker already registered for this name |
| ENOMEM | MAX_BROKERS limit reached |
| ENOENT | No broker registered for name (destroy), config entry not found |
| EMSGSIZE | Payload exceeds SOCKBUS_MAX_MSG_SIZE |
| ECONNRESET | Broker closed the connection |
| ENAMETOOLONG | Host portion of address exceeds buffer |

---

## 8. Threading

- **Broker thread:** One per bus. Owns all client socket I/O. Protected by per-broker mutex.
- **Client handles:** Each has a `pthread_mutex_t` protecting recv buffer state.
  Multiple threads may share a handle if they serialize access.
- **Global registry:** Protected by `g_lock` mutex. Accessed during create/destroy.
- **Shutdown:** `atomic_int running` flag (C11 `<stdatomic.h>`) for lock-free
  shutdown signaling between destroyer and broker thread.

---

## 9. Platform Requirements

- **OS:** Linux (uses `accept4`, `pipe2`, `SOCK_CLOEXEC`, `SOCK_NONBLOCK`)
- **Standard:** C11 (`-std=c11`)
- **POSIX:** `pthread`, `poll`, TCP sockets
- **Libraries:** `-lpthread`
- **GNU extensions:** `_GNU_SOURCE` for `accept4`, `pipe2`

---

## 10. Build

```bash
make              # Build libsockbus.so
make test         # Build + run 17 unit tests
sudo make install # Install to /usr/local/{lib,include}
make clean        # Remove build artifacts
```

**Compiler flags:** `-std=c11 -Wall -Wextra -Werror -O2 -fPIC`
**Link flags:** `-lpthread`
**Output:** `libsockbus.so` (shared library)
**Install targets:** `/usr/local/lib/libsockbus.so`, `/usr/local/include/sockbus.h`

---

## 11. Limitations

- **Linux only.** Uses GNU extensions (`accept4`, `pipe2`, `SOCK_CLOEXEC`).
- **Lossy by design.** Slow readers silently lose frames. Architectural choice.
- **No message ordering guarantees across buses.** Each bus is independent.
- **32-client hard limit** per broker. Compile-time constant.
- **16-broker hard limit** per process. Compile-time constant.
- **Partial send = dead client.** If the kernel cannot send a complete frame
  in one `MSG_DONTWAIT` call, the client's stream is considered corrupted
  and the client is disconnected.
- **No reconnect logic.** Consumer responsibility.
- **No encryption.** Plaintext TCP. Intended for trusted networks.
