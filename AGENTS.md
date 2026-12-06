# AGENTS.md - smux Project Context

## This fork

`github.com/burrowee-git/smux` is Burrowee's fork of `xtaci/smux`. Upstream is
the main line; our changes are a small secondary layer on top of it.

- **Branches.** `dev` carries upstream plus our commits; work branches from
  `dev`. Upstream merges are by sha, upstream's side on every conflict, then our
  commits are re-applied only where a regression test or the mixed-version test
  needs them. Upstream's `.github/` is removed in each merge (no Actions here).
- **Fetch upstream with `--no-tags`**, and **never `git push --tags`**: upstream
  publishes plain `v1.5.N` tags that collide with our older ones.
- **Tags.** Our series is `v1.5.62-burrowee.N`, never a bare upstream number;
  a later upstream base moves the prefix to that release.
- **Vendored marking.** Every upstream-origin path, and `internal/oldpeer/`, is
  named in `.gitattributes` as `linguist-vendored`, so `size-lint` and
  `comment-lint` skip it and upstream's comments stay. Files of ours are not
  marked, carry no comments, and keep to 1000 lines per file and 50 per
  function. An edit of ours inside an upstream file stays as small as the fix.

## Project Overview
**smux** (Simple Multiplexing) is a multiplexing library for Golang. It allows multiple logical streams to share a single underlying connection (like TCP or KCP). It is designed for reliability and ordering, and is a core component of [kcp-go](https://github.com/xtaci/kcp-go) and [kcptun](https://github.com/xtaci/kcptun).

## Key Features
- **Multiplexing**: Multiple streams over one connection.
- **Flow Control**: Token bucket controlled receiving and per-stream sliding window (protocol v2+).
- **Memory Efficiency**: Shared receive buffer among streams to control overall memory usage.
- **Low Overhead**: Minimized header (8 bytes).
- **Traffic Shaping**: Built-in fair queue traffic shaping.

## Architecture & Components

### 1. Session (`session.go`)
The `Session` struct is the main manager for a multiplexed connection.
- Manages the underlying `io.ReadWriteCloser`.
- Handles the creation and acceptance of streams.
- Manages the shared receive buffer and token bucket.
- **Key Methods**: `Client`, `Server`, `OpenStream`, `AcceptStream`.

### 2. Stream (`stream.go`)
The `Stream` struct represents a logical stream within a session.
- Implements `net.Conn` interface (Read, Write, Close, etc.).
- Handles data buffering and flow control.
- **Key Methods**: `Read`, `Write`, `Close`.

### 3. Frame (`frame.go`)
Defines the wire format for data transmission.
- **Header Format** (8 bytes):
  - `VERSION` (1 byte): Protocol version (1 or 2).
  - `CMD` (1 byte): Command type (`SYN`, `FIN`, `PSH`, `NOP`, `UPD`).
  - `LENGTH` (2 bytes): Payload length.
  - `STREAMID` (4 bytes): Stream identifier.
- **Commands**:
  - `cmdSYN`: Stream open.
  - `cmdFIN`: Stream close (EOF).
  - `cmdPSH`: Data push.
  - `cmdNOP`: No operation (keep-alive).
  - `cmdUPD`: Window update (v2 only).

### 4. Configuration (`mux.go`)
The `Config` struct allows tuning the session.
- **Key Fields**: `Version`, `KeepAliveInterval`, `MaxFrameSize`, `MaxReceiveBuffer`, `MaxStreamBuffer`.

### 5. Traffic Shaping (`shaper.go`)
Implements traffic shaping logic to ensure fair bandwidth usage among streams.

## Development Guidelines

### Testing
- Never a bare `go test` on the workstation. Feature work runs the suite on
  the DEV VM with `dev-test run --feature <feature dir>` (or `dev-test run .`);
  the pre-land runs it on the CI box through `ci-test` (native path; this repo
  ships no `ci/run-tests.sh`).
- `mixed_version_test.go` runs a session over `net.Pipe` between this code and
  our v1.5.58, kept verbatim in `internal/oldpeer/` (package clause the only
  edit), in each direction at protocol v1 and v2. It guards wire compatibility
  with deployed peers; keep it green on every upstream merge.
- Benchmarks are not part of the gate.

### Coding Conventions
- Follow standard Go coding conventions (formatting, naming, etc.).
- Ensure backward compatibility when modifying protocol-related code.
- Pay attention to concurrency and locking, as `Session` and `Stream` are heavily concurrent.

## Common Tasks

### Creating a Client Session
```go
conn, _ := net.Dial(...)
session, _ := smux.Client(conn, nil) // nil for default config
stream, _ := session.OpenStream()
```

### Creating a Server Session
```go
conn, _ := listener.Accept()
session, _ := smux.Server(conn, nil)
stream, _ := session.AcceptStream()
```

### Protocol Versions
- **Version 1**: Basic multiplexing.
- **Version 2**: Adds `cmdUPD` for flow control (window updates).

## File Structure
- `alloc.go`: Memory allocation utilities.
- `frame.go`: Frame definition and parsing.
- `mux.go`: Configuration and entry points.
- `session.go`: Session logic.
- `stream.go`: Stream logic.
- `shaper.go`: Traffic shaping logic.
- `*_test.go`: Tests for respective components.
