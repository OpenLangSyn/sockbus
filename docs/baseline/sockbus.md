# SockBus

Updated: 2026-03-17

## What It Is

A TCP socket IPC library (C++17). Broker-based broadcast bus with length-prefixed framing.
Bytes in, bytes out, broadcast to all readers including sender.
No routing, no parsing, no protocol logic.

## Location

- Header: `include/sockbus.hpp`
- Implementation: `src/sockbus.cpp`
- Tests: `tests/unit_test.cpp` (48 tests)
- Spec: `docs/SOCKBUS_SPEC.md` (v2.0.0)
- Compiled: `libsockbus.a` (static)

## Current State

### API

**Free functions (bus lifecycle):**

| Function | Signature | Purpose |
|----------|-----------|---------|
| sockbus::create | `void (string_view name, size_t size = 0)` | Start broker (TCP listener thread) |
| sockbus::destroy | `void (string_view name)` | Stop broker, close listener, disconnect all |

**Bus class (RAII handle):**

| Method | Signature | Purpose |
|--------|-----------|---------|
| Bus (ctor) | `explicit Bus(string_view name)` | Connect to broker |
| ~Bus (dtor) | | Disconnect from broker |
| write | `size_t (const uint8_t* data, size_t len)` | Write to bus (broadcast via broker) |
| write | `size_t (string_view sv)` | Write string_view overload |
| read | `size_t (uint8_t* buf, size_t len)` | Non-blocking read (one frame per call) |
| read_wait | `size_t (uint8_t* buf, size_t len, int timeout_ms = -1)` | Blocking read with timeout |
| set_reader_name | `void (string_view label)` | Set debug label for connection |
| name | `string_view () const` | Get bus name |

All errors throw `std::system_error`. Bus supports move semantics, no copy.

### Architecture

- **Broker per bus:** Each `sockbus::create()` starts a listener thread on the resolved host:port.
  Broker accepts connections, receives frames, broadcasts to all connected clients.
- **Wire frame:** 4-byte uint32_t payload length (network byte order) + payload.
- **Broadcast semantics:** Writer receives its own writes.
- **Lossy for slow readers:** `EAGAIN` on send = frame dropped (not buffered).
- **Thread-safe:** Per-client `std::mutex` protects recv state.

### Name Resolution

- Literal `"host:port"` — used directly, no config needed.
- Symbolic name — resolved via `$SOCKBUS_CONF` or `/etc/sockbus/buses.conf`.
- Config format: `name host:port` (# comments, blank lines OK).

### Constants

| Constant | Value | Purpose |
|----------|-------|---------|
| DEFAULT_SIZE | 64 KB | Default per-client recv buffer |
| MAX_NAME | 256 | Max bus name length |
| MAX_READERS | 32 | Max concurrent clients per broker |
| READER_NAME_LEN | 32 | Max debug label length |
| MAX_MSG_SIZE | 64 KB - 4 | Max payload (recv buffer minus frame header) |

### Build

```bash
make              # Build libsockbus.so
make test         # Run 48 unit tests
sudo make install # Install to /usr/local/lib + /usr/local/include/
# Flags: -std=c++17 -Wall -Wextra -Werror -O2 -fPIC
# Links: -lpthread
```

### Test Suite

| File | Tests | What it covers |
|------|-------|----------------|
| unit_test.cpp | 48 | Lifecycle (create/destroy, duplicate, error cases, custom size, broker reuse), open/close (error cases, multiple handles), write (error cases, 1-byte, exact max, oversize, binary nulls), read (error cases, non-blocking empty, small buffer truncation, frame consumption), broadcast (self-echo, multi-reader, multi-writer, sequential, rapid fire), blocking read (timeout, data, zero=poll, error cases, immediate return), reader name (set, long truncation), data integrity (large 32KB, full 0x00–0xFF pattern), multi-bus (two buses, isolation, three buses), address/config (literal, symbolic, unknown), edge cases (write after reader close, read after writer close, extra reads, interleaved r/w, 4-reader fan-out), C++17-specific (bus name, move semantics) |

## Known Limitations

- Lossy by design: slow readers silently dropped (architectural choice)
- Partial send on broadcast marks client as dead (stream corrupted)
- 32-client hard limit per broker
- 16-broker hard limit per process
- No reconnect logic in library (consumer responsibility)
