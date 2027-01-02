# socket-io

English | [简体中文](README.zh-CN.md)

Pure-Lin Socket.IO protocol **v5** server event layer for Lin: namespaces, rooms, events, acknowledgement callbacks, and binary events. The protocol core (`SocketIoCore`) is a deterministic Sans-IO state machine — it takes `engine_io.EngineIoEvent` values plus a caller-supplied `nowMs`, and produces `engine_io.EngineIoCommand` values plus `SocketIoOutput` events. No IO, no clock, no globals in the core.

- Package: `lin-community/socket-io` `0.1.10`
- Lin: `>=0.22.0`
- Dependency: `lin-community/engine-io >=0.1.4`, standard library (`std.json` strict parser, `std.rand`, `std.encoding`, `std.time`, `std.tls`)
- Pure Lin: no FFI, no `unsafe`, no third-party native libraries
- Protocol: Socket.IO protocol **v5** (`socket.io-client@4.x`, verified against `socket.io-client@4.8.1`) on Engine.IO protocol v4 (`engine.io-client@6.x`)
- Recent updates (`0.1.8`–`0.1.10`): modular JSON codec (`iojson.lin`, `iojson_parse.lin`, `iojson_scan.lin`, `iojson_float.lin`), zero-slice packet decode with `U64` bitmask placeholder tracking, single-buffer binary packet encoding, direct room/namespace member broadcast, and Lin `0.22.0` GA alignment.

## Install

```toml
[dependencies]
"lin-community/socket-io" = ">=0.1.10"
```

```bash
lin add lin-community/socket-io --version ">=0.1.10"
```

## Quick Start (High-Level `SocketIoServer`)

`SocketIoServer` wraps `engine_io.EngineIoServer` and `SocketIoCore` with an internal event pump. All user callbacks (`OnConnect`, `On`, `OnDisconnect`) execute strictly outside internal locks so handlers can safely re-enter `Join`, `Leave`, `Emit`, `ToRoom`, `Broadcast`, and `Close`.

```lin
import engine_io { EngineIoOptions }
import socket_io { IoValue; SocketIoOptions; SocketIoServer }

pub fun Main() -> I64 {
	let srv = match SocketIoServer.New(EngineIoOptions.Default(), SocketIoOptions.Default()) {
		.Ok(s) => s
		.Err(e) => { Println(e.ToString()); return 1 }
	}
	_ = srv
		.OnConnect((s, sock, sid, _nsp) => {
			_ = s.Join(sock, "lobby")
			_ = s.Emit(sock, "welcome", [IoValue.Str("hello " + sid)])
		})
		.On("chat", (s, _sock, args) => {
			_ = s.ToRoom("lobby", "chat", args)
		})
		.OnDisconnect((_s, _sock, _reason) => {})
	match srv.Listen("127.0.0.1", 3000) {
		.Ok(_) => {}
		.Err(e) => { Println(e.ToString()); return 1 }
	}
	match srv.Start() {
		.Ok(_) => {}
		.Err(e) => { Println(e.ToString()); return 1 }
	}
	0
}
```

## Quick Start (Sans-IO `SocketIoCore`)

A complete pump: `engine_io.EngineIoServer` owns transport/IO, `SocketIoCore` owns the Socket.IO state machine, and the application loop drains both sides.

```lin
import engine_io { EngineIoCommand; EngineIoEvent; EngineIoOptions; EngineIoServer }
import socket_io { IoValue; SocketIoCore; SocketIoOptions; SocketIoOutput }
import std.time

pub fun Main() -> I64 {
	var server = match EngineIoServer.New(EngineIoOptions.Default()) {
		.Ok(s) => s
		.Err(e) => { Println(e.ToString()); return 1 }
	}
	match server.Listen("127.0.0.1", 3000) {
		.Ok(_) => {}
		.Err(e) => { Println(e.ToString()); return 1 }
	}
	match server.Start() {
		.Ok(_) => {}
		.Err(e) => { Println(e.ToString()); return 1 }
	}
	var core = match SocketIoCore.New(SocketIoOptions.Default()) {
		.Ok(c) => c
		.Err(e) => { Println(e.ToString()); return 1 }
	}
	let events = server.Events()
	let cmds = server.Commands()
	let start = time.Instant.Now()
	for true {
		let now = start.Elapsed().AsMillis()
		match events.RecvTimeoutMs(50) {
			.Ok(ev) => {
				let outs = core.HandleEngineEvent(ev, now)
				for o in outs {
					match o {
						.SocketConnected{ socket; sid; nsp; auth: _ } => {
							match core.Join(socket, "lobby") { .Ok(_) => {} .Err(_) => {} }
							let args: List[IoValue] = [IoValue.Str("hello " + sid)]
							_ = core.Emit(socket, "welcome", args)
						}
						.Event{ socket; nsp: _; event; args; ackId } => {
							if event == "echo" {
								match ackId {
									.Some(id) => { _ = core.AckBack(socket, id, args) }
									.None => {}
								}
							}
						}
						_ => {}
					}
				}
			}
			.Empty => {}
			.Closed => { break }
		}
		// Ack timeout sweep (call every loop; recommended <= 50 ms).
		let timeouts = core.Tick(now)
		for to in timeouts {
			match to {
				.AckTimeout{ socket: _; nsp: _; ackId: _ } => {}
				_ => {}
			}
		}
		// Forward core commands to engine-io.
		let pending = core.TakeEngineCommands()
		for cmd in pending {
			match cmds.TrySend(cmd) {
				.Ok => {}
				.Full => { /* backpressure: retry or bound per-session queue */ }
				.Closed => {}
			}
		}
		// Clear outputs produced by direct calls (Join/Emit/Accept/Reject/Disconnect).
		_ = core.TakeOutputs()
	}
	server.Close()
	0
}
```

`NextEvent`-style pull loops are simply `events.RecvTimeoutMs(...)` + `core.HandleEngineEvent` + `core.Tick`; the library never calls application callbacks and never blocks on user code.

## API Surface

### Types & Errors

| Type | Fields / Purpose |
| :--- | :--- |
| `IoValue` | `Null`, `Bool(Bool)`, `Int(I64)`, `Float(F64)`, `Str(String)`, `Arr(List[IoValue])`, `Obj(List[IoEntry])`, `Binary(List[U8])` |
| `IoEntry` | `key: String`, `val: IoValue` (ordered object entry) |
| `SioPacketKind` | `Connect=0`, `Disconnect=1`, `Event=2`, `Ack=3`, `ConnectError=4`, `BinaryEvent=5`, `BinaryAck=6` |
| `SioPacket` | `kind`, `nsp`, `ackId: ?U64`, `data: IoValue` |
| `SocketIoOptions` | Defaults and strict range validation (see table below) |
| `SocketIoError` | `kind: SocketIoErrorKind`, `message: String`; `New`, `ToString()` → `"socket-io: " + message` |
| `SocketIoOutput` | `SocketConnected{socket,sid,nsp,auth}`, `Event{socket,nsp,event,args,ackId}`, `Ack{socket,nsp,ackId,args}`, `AckTimeout{socket,nsp,ackId}`, `Disconnected{socket,nsp,reason}`, `ConnectRejected{socket,nsp,message}` |

### JSON & Packet Codecs

| Function | Purpose |
| :--- | :--- |
| `ParseJson(s, maxDepth) -> IoValue ! SocketIoError` | Strict RFC 8259 parse via `std.json.ParseWith` (`allowDuplicateKeys: false`); errors are `BadJson` with message `"iojson: <reason> at offset <n>"` |
| `StringifyJson(v) -> String ! SocketIoError` | Compact ordered `IoValue` writer; rejects `Binary` and non-finite floats |
| `FormatFloatJson(v) -> String ! SocketIoError` | Deterministic float formatting (15 significant digits, fixed for `[1e-6, 1e21)`, scientific otherwise; no `F64.ToString`, no `Sqrt`) |
| `EncodeSioPacket(p) -> struct(String, List[List[U8]]) ! SocketIoError` | Encode text packet + ordered binary attachments (recursive placeholder extraction) |
| `DecodeSioPacket(text, attachments, maxAttachments, maxDepth) -> SioPacket ! SocketIoError` | Decode packet, validate grammar/shape/limits, rebuild `Binary` from placeholders, reject unused attachments |

### Core State Machine (`SocketIoCore`)

| Method | Purpose |
| :--- | :--- |
| `New(opts)` | Validate options; register default namespace `"/"` |
| `RegisterNamespace(nsp)` | Register namespace (no-op if exists; `Limit` when exceeding `maxNamespaces`; names start with `/`, no `,`, length 1..128) |
| `HandleEngineEvent(ev, nowMs)` | Process one `engine_io` event, returning `List<SocketIoOutput>`; commands collect in internal queue |
| `Tick(nowMs)` | Emit `AckTimeout` outputs for expired pending acks |
| `Accept(socket)` / `Reject(socket, message)` | Accept/reject pending connections when `requireAccept = true` |
| `Join(socket, room)` / `Leave(socket, room)` | Room membership (limits enforced; leave is idempotent) |
| `Emit(socket, event, args)` | Send event to one connected socket (`BinaryEvent` when payload contains `Binary`) |
| `EmitWithAck(socket, event, args, timeoutMs, nowMs)` | Send event with fresh ack id and register deadline; returns `U64` ack id |
| `AckBack(socket, ackId, args)` | Reply to peer-initiated event ack (`Ack`/`BinaryAck`, echoes the exact ack id) |
| `EmitToRoom(room, event, args)` | Broadcast to connected room members (pure-text events encode once per namespace and emit a single `EngineIoCommand.BroadcastText`; binary events send ordered `SendText` + `SendBinary` per session) |
| `EmitToNamespace(nsp, event, args)` | Broadcast to all connected sockets in a namespace via a single `EngineIoCommand.BroadcastText` for pure-text events (`UnknownNamespace` if unregistered) |
| `Disconnect(socket)` | Send Socket.IO `DISCONNECT` packet for that namespace socket and remove it |
| `DisconnectEngine(socket, reason)` | Send `EngineIoCommand.CloseSession` and remove all namespace sockets of that engine session |
| `TakeEngineCommands()` / `TakeOutputs()` | Drain queued commands / direct-call outputs |
| `SocketCount()` / `RoomCount()` / `SocketSid(id)` / `SocketNamespace(id)` / `BadPacketCount()` | Introspection and diagnostics |

### High-Level Server (`SocketIoServer`)

Available on targets with `HAS_NET && HAS_THREADS`. Callback types:
- `SioConnectHandler = (SocketIoServer, I64, String, String) -> Unit` (`srv, socketId, sid, nsp`)
- `SioEventHandler = (SocketIoServer, I64, List[IoValue]) -> Unit`
- `SioDisconnectHandler = (SocketIoServer, I64, String) -> Unit`

| Method | Purpose |
| :--- | :--- |
| `New(eioOpts, sioOpts)` | Create server backed by `EngineIoServer` and `SocketIoCore` |
| `OnConnect(handler)` / `On(event, handler)` / `OnDisconnect(handler)` | Register handlers (executed outside internal locks; chainable) |
| `Join(socket, room)` / `Leave(socket, room)` | Room membership (reentrant-safe from callbacks) |
| `Emit(socket, event, args)` | Emit event to one socket (reentrant-safe from callbacks) |
| `ToRoom(room, event, args)` | Broadcast to room via single `BroadcastText` for pure-text events |
| `Broadcast(nsp, event, args)` | Broadcast to namespace via single `BroadcastText` for pure-text events |
| `Listen(host, port)` / `ListenTls(host, port, cfg)` | Bind plaintext HTTP/WS or native `std.tls` HTTPS/WSS listener |
| `Start()` / `Port()` / `Close()` | Start pump coroutine, read bound port, idempotent shutdown |

### Options (`SocketIoOptions`)

| Field | Default | Validation |
| :--- | ---: | :--- |
| `ackTimeoutMs` | `5000` | `>= 1` |
| `maxNamespaces` | `64` | `1..256` |
| `maxRoomsPerSocket` | `64` | `1..1024` |
| `maxRoomNameLen` | `128` | `1..256` |
| `maxEventNameLen` | `128` | `1..256` |
| `maxArgs` | `16` | `1..64` |
| `maxPacketBytes` | `1000000` | `1024..67108864` |
| `maxAttachments` | `32` | `0..32` |
| `maxJsonDepth` | `64` | `1..128` |
| `requireAccept` | `false` | when `true`, CONNECT waits for `Accept`/`Reject` |

Invalid options return `Err(SocketIoError.New(.InvalidConfig, "option <field>: <reason>"))`.

## Wire Format Examples (S-4)

`EncodeSioPacket` produces `<type>[<attachments>-][<nsp>,][<ackId>][JSON]`:

| Packet | Text | Attachments |
| :--- | :--- | :--- |
| CONNECT `/` (no data) | `0` | — |
| CONNECT `/admin` `{"token":"123"}` | `0/admin,{"token":"123"}` | — |
| CONNECT response `/` `{"sid":"abc"}` | `0{"sid":"abc"}` | — |
| DISCONNECT `/` | `1` | — |
| EVENT `/` `["foo"]` | `2["foo"]` | — |
| EVENT `/admin` `["bar"]` | `2/admin,["bar"]` | — |
| BINARY_EVENT `/admin` ack `13` `["test", Binary]` | `51-/admin,13["test",{"_placeholder":true,"num":0}]` | `[att0]` |
| EVENT `/` ack `1` `["ev",1]` | `21["ev",1]` | — |
| ACK `/admin` ack `13` `["ok"]` | `3/admin,13["ok"]` | — |
| ACK `/` ack `7` `[1,2]` | `37[1,2]` | — |
| CONNECT_ERROR `/` `{"message":"Not authorized"}` | `4{"message":"Not authorized"}` | — |
| BINARY_EVENT `/admin` `["baz", Binary, Binary]` | `52-/admin,["baz",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]` | `[a0,a1]` |
| BINARY_ACK `/` ack `3` `[Binary]` | `61-3[{"_placeholder":true,"num":0}]` | `[a0]` |

Notes:
- `Event`/`Ack` payloads containing `Binary` are automatically promoted to `BinaryEvent`/`BinaryAck`; explicit binary kinds with zero binaries are rejected.
- `AckBack(socket, ackId, args)` echoes the exact `ackId` (e.g. ack id `1` → `31["ok"]`), which is what `socket.io-client` matches against its callback registry.
- Binary packets require a declared attachment count in `1..maxAttachments` (`50-...` and `5-...` are rejected); attachment counts must match supplied attachments and every attachment must be referenced by a placeholder.
- Incoming binary events/acks are assembled across multiple engine-io messages (`BinaryEvent`/`BinaryAck` text followed by N `MessageBinary` frames); an intervening text packet or missing binary marks the pending packet as bad (`BadPacketCount`) and discards it.

## IoValue / JSON Limits

The JSON layer builds on `std.json.ParseWith` (strict RFC 8259) with recursive `IoValue` conversion, while serialization is an ordered `IoValue` writer with deterministic float formatting (chunked `WriteJsonString` directly into the builder in `0.1.6`).

- **Strict parsing**: rejects duplicate keys, trailing characters, comments, single quotes, `NaN`/`Infinity`, leading zeros, `"1."`, `".5"`, unescaped control characters, invalid escapes, lone UTF-16 surrogates, invalid UTF-8 inside strings, and nesting deeper than `maxDepth`. `1e999` reports `"iojson: number out of range at offset 0"`.
- **Depth**: `std.json` counts containers; `maxJsonDepth = 64` accepts 64 nested containers and rejects the 65th (default test), `maxDepth = 1` accepts one container level.
- **Numbers**: integers that fit `I64` become `Int`; decimal/exponent or overflowing literals become `Float` (non-finite results rejected). Encoding uses 15 significant digits with round-half-up on the last digit; it is not shortest-round-trip formatting and has no `BigInt`.
- **Object key order**: `IoValue.Obj(List[IoEntry])` preserves the order supplied by callers during encoding and placeholder traversal. On **decode**, `std.json` represents objects as a hash `Map`, so decoded `Obj` entries are in `std.json` Map iteration order, not source order; semantic round-trips are preserved and re-encoding renumbers binary placeholders consistently. This is the documented reconciliation of legacy S-3 key-order expectations with the top-level `std.json.ParseWith` contract.
- **Legacy S-3 differences (intentional)**: duplicate keys are rejected (strict mode), UTF-8 inside JSON strings is validated, `-0` parses as `Int 0`, and depth accounting follows `std.json` container counting.
- **Binary**: `IoValue.Binary` is valid only inside EVENT/ACK payloads; serializing `Binary` directly or placing it in CONNECT/CONNECT_ERROR/DISCONNECT returns `BadJson`/`BadPacket`.

## Performance Baselines

Measured on `aarch64-macos` with `Lin 0.22.0` (errors/validation/limits always active; results accumulated into a kept sink; 100% safe pure Lin / zero `unsafe`):

```bash
lin bench --opt speed --time 100ms --samples 3 .
```

| Benchmark | `0.1.9` Baseline | `0.1.10` Optimized | Delta | B/op | Allocs/op | Notes |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `BenchEncodeDecodeEventPacket` | `1.58 us` (`292 B / 5a`) | `1.3 us` | `-15.4%` | `289 B` | `5` | Rotating 8 varied EVENT packets (nsp/ack), zero-slice decode + strict parse |
| `BenchBinaryPlaceholderExtract16` | `18.34 us` (`8.1 KB / 50a`) | `14.7 us` | `-19.8%` | `4.3 KB` | `38` | 16 nested Binary values: single-buffer encode + `U64` bitmask placeholder decode |
| `BenchCoreRoomBroadcast100Members` | `11.00 us` (`1.5 KB / 11a`) | `3.8 us` | `-65.9%` | `1.3 KB` | `8` | Pure Sans-IO 100-member room broadcast (direct member iteration + text fast path) |
| `BenchFormatFloatJsonSamples` | `229.65 ns` (`16 B / 1a`) | `150.2 ns` | `-34.6%` | `16 B` | `1` | Rotating 8 floats across fixed/scientific paths (2-digit pair table + branch pruning) |
| `BenchJsonParseStringifyRoundTrip` | `2.64 us` (`822 B / 10a`) | `2.3 us` | `-13.2%` | `748 B` | `10` | 4 rotating nested JSON documents direct strict parse + stringify |

Key `0.1.10` optimizations:
- Zero-slice `DecodeSioPacket` / `ScanSioHeader` fast path (`TryFastParseJsonAt` / `TryFastParseJsonWithBinaryAt`) with `U64` bitmask placeholder tracking (`0` heap allocations for `used` tracking up to 64 attachments).
- Single-buffer binary packet encoding in `EncodeSioPacket` (`CountIoBinaries` pre-sizes `attachments` and header+body `StringBuilder` once, eliminating intermediate `bodyStr` copy).
- Direct room/namespace member metadata (`RoomMember` / `engineSession`) and `EncodeTextEventPacket` fast path eliminating 100 per-member `sockets.Get` lookups and `BuildEventData` copies on `BroadcastText`.
- Two-digit `DIGIT_PAIRS` extraction and split exponent-range scaling in `@NoGC` `FormatFloatIntoBuf`, plus `@Cold` error paths and fast compact-JSON `SkipWs`.

## Testing & Interop

- **Layer 1 (functional/RFC vectors)**: `iojson_test.lin` covers S-3 parse/stringify/float golden vectors, depth limits, strict reject matrix, random round-trip (seed 3), invalid UTF-8; `packet_test.lin` covers S-4 golden encode/decode tables, nested binary round-trips, and the full reject matrix; `core_test.lin` covers connect/auth/custom namespace, unknown namespace, `requireAccept` accept/reject, first-packet-not-connect protocol close, event/ack round-trips, server `EmitWithAck` timeout, binary assembly/out-of-order cleanup, rooms join/leave/broadcast, room/socket/namespace limits, disconnect cleanup, namespace isolation, engine disconnect cleanup, and option bounds.
- **Layer 2 (adversarial)**: duplicate keys, malformed JSON/packets, invalid base64/polling, oversize packet flood (`TestStressOversizedAndBackpressureProtection`), oversized inbound text/binary and attachment byte budgets, unused/mismatched binary attachments, ack id > 2^53-1, namespace/room/event/args bounds, fuzz 5,000 random `MessageText` packets (`TestFuzzHandleEngineEvent`, seed 9) with post-fuzz usability assertions.
- **Layer 3 (stress & race)**:
  - `TestStressSocketIoRoomBroadcastAndAck` (pure Sans-IO single-owner owner core simulating 6 clients): 6 clients join 3 rooms, 1,000 room broadcasts + 100 server ack-callback messages, mixed oversized/malformed/binary-without-pending malicious packets; asserts exactly 6,100 valid commands delivered (100% of valid messages), 100 ack outputs, controlled `badPackets` growth, room/ack cleanup, and `--race` green.
  - `TestStressBoundedRoomFanout` (200 rounds × 6 members), `TestStressIntegrationConcurrentClients` (6 real concurrent WebSocket clients through `EngineIoServer` + pump, join + 20 ack-callback echo events each), and the integration tests below. `lin test --no-cache --race .` passes all 42 tests.
  - Backpressure/OOM protection: core enforces `maxPacketBytes` on inbound text and cumulative binary attachment bytes, `maxAttachments`, `maxArgs`, `maxEventNameLen`, `maxJsonDepth`; outbound encode checks text + attachments total before emitting any command; `EmitWithAck` does not consume ack ids on failed encode. Transport backpressure/queue overflow is owned by `engine-io`'s bounded channels; callers drain `TakeEngineCommands()`/`TakeOutputs()` each loop and should retry on `TrySend` `.Full`.
- **Layer 4 (benchmarks)**: `socket_io_bench_test.lin` with the 5 `@Bench` cases above.
- **Integration (`integration_test.lin`)**: `TestIntegrationConnectEventAckBinary` (WS direct: CONNECT response, event ack echo, binary event in/out), `TestIntegrationPollingTransport` (raw HTTP polling CONNECT/EVENT/ACK), `TestIntegrationUpgradeThenEvent` (polling handshake → WebSocket probe/upgrade → CONNECT/EVENT), `TestStressIntegrationConcurrentClients`.
- **Node interop (`interop/`)**: `socket.io-client@4.8.1` via `node interop/run.mjs`; assertions cover default namespace auth `ok`, `welcome` + binary `bin`, `echo` ack, `binin`→`binout`, two clients joining/room broadcast, `/admin` `admin_welcome` + `who` ack, bad auth `connect_error` with `"Not authorized"`, and `quit` disconnect reason `"io server disconnect"`, printing `INTEROP OK`.
  - Fidelity note: `SocketIoCore.DisconnectEngine` closes the Engine.IO session per S-5 (`CloseSession`, no extra Socket.IO packet). For the S-7 assertion that `quit` yields reason `"io server disconnect"` in `socket.io-client`, the interop server first sends the protocol-level namespace `DISCONNECT` (`core.Disconnect`) and then forwards `CloseSession` for the same engine session, so both the namespace disconnect reason and engine close occur. Local interop evidence: `INTEROP OK` (exit 0).

```bash
lin fmt --check .
lin check --deny-warnings .
lin test --no-cache .
lin test --no-cache --race .
lin bench . --samples 5 --time 200ms
node interop/run.mjs
```

## Known Limitations

- **Dependency Alias**: The package imports `lin-community/engine-io >=0.1.4` under the alias `engine_io` (`engine_io = { pkg = "lin-community/engine-io", version = ">=0.1.4" }`) because Lin import names cannot contain hyphens; `lin.lock` pins the registry-resolved commit.
- Server only: no Socket.IO client implementation, no Redis/cluster adapter, no connection state recovery, no custom parser hooks, no `json-strict` adapter layer, and no Engine.IO handshake ownership (delegated to `engine-io`). Native TLS 1.3 is supported via `SocketIoServer.ListenTls`.
- Single process: rooms, namespaces, sockets, and pending acks live in one Sans-IO `SocketIoCore`; scaling out requires an external adapter (not provided).
- Event queues are not inside `SocketIoCore`: callers must drain `TakeEngineCommands()` and `TakeOutputs()` (and `Tick()` outputs); `engine-io` provides bounded event/command channels and reports dropped events when full.
- Namespace names must start with `/` (default `"/"`), must not contain `,`, and are limited to 1..128 bytes; room names are limited by `maxRoomNameLen`; event names 1..`maxEventNameLen`; args `<= maxArgs`.
- JSON limitations: strict `std.json.ParseWith` parsing; decoded object key order follows `std.json` Map iteration (not source order); floats format with 15 significant digits (not shortest round-trip) and reject non-finite values; no `BigInt`; `Binary` only inside EVENT/ACK payloads; encoding depth guard is 256 while decode `maxJsonDepth` is capped at 128 by options validation.
- Interop runnable entry is `src/interop_server.lin` (`lin run src -- --port 0`) because a file under `interop/` cannot import the package module; `interop/server.lin` is a documented stub and `interop/run.mjs` starts the working entry point.
- No automatic `macos-latest` CI; supported CI matrix is Ubuntu + Windows tracking the stable Lin release channel (`>=0.22.0`).

## License

Apache-2.0
