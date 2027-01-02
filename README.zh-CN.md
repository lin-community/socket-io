# socket-io

[English](README.md) | 简体中文

纯 Lin 实现的 Socket.IO 协议 **v5** 服务端事件层：命名空间、房间、事件、确认回调（ack）与二进制事件。协议核心（`SocketIoCore`）是确定性的 Sans-IO 状态机——只接收 `engine_io.EngineIoEvent` 与调用方传入的 `nowMs`，产出 `engine_io.EngineIoCommand` 与 `SocketIoOutput`；核心内无 IO、无时钟、无全局变量。

- 包名：`lin-community/socket-io` `0.1.10`
- Lin 版本：`>=0.22.0`
- 依赖：`lin-community/engine-io >=0.1.4`、标准库（`std.json` 严格解析、`std.rand`、`std.encoding`、`std.time`、`std.tls`）
- 纯 Lin：无 FFI、无 `unsafe`、无第三方原生库
- 协议：Socket.IO protocol **v5**（`socket.io-client@4.x`，已与 `socket.io-client@4.8.1` 互通验证），底层为 Engine.IO protocol v4（`engine.io-client@6.x`）
- 近期更新（`0.1.8`–`0.1.10`）：JSON 编解码模块化拆分（`iojson.lin`、`iojson_parse.lin`、`iojson_scan.lin`、`iojson_float.lin`）、零切片包解码与 `U64` 位掩码二进制占位符追踪、单缓冲区二进制包编码、房间/命名空间直通广播，并适配 Lin `0.22.0` GA。

## 安装

```toml
[dependencies]
"lin-community/socket-io" = ">=0.1.10"
```

```bash
lin add lin-community/socket-io --version ">=0.1.10"
```

## 快速开始（高层 `SocketIoServer`）

`SocketIoServer` 封装 `engine_io.EngineIoServer` 与 `SocketIoCore` 并内置事件泵。所有用户回调（`OnConnect`、`On`、`OnDisconnect`）均严格在内部锁外执行，可安全重入调用 `Join`、`Leave`、`Emit`、`ToRoom`、`Broadcast`、`Close`。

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

## 快速开始（Sans-IO `SocketIoCore`）

完整 pump：`engine_io.EngineIoServer` 负责传输/IO，`SocketIoCore` 负责 Socket.IO 状态机，应用循环负责排空两侧事件与命令。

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
						.SocketConnected{ socket; sid; nsp: _; auth: _ } => {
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
		// ack 超时扫描（每轮调用，建议 <= 50 ms）。
		let timeouts = core.Tick(now)
		for to in timeouts {
			match to {
				.AckTimeout{ socket: _; nsp: _; ackId: _ } => {}
				_ => {}
			}
		}
		// 把核心命令转发给 engine-io。
		let pending = core.TakeEngineCommands()
		for cmd in pending {
			match cmds.TrySend(cmd) {
				.Ok => {}
				.Full => { /* 背压：重试或按会话做有界队列 */ }
				.Closed => {}
			}
		}
		// 清空 Join/Emit/Accept/Reject/Disconnect 等直接调用产生的输出。
		_ = core.TakeOutputs()
	}
	server.Close()
	0
}
```

`NextEvent` 风格拉取循环就是 `events.RecvTimeoutMs(...)` + `core.HandleEngineEvent` + `core.Tick`；库内部不会回调用户代码，也不会在用户代码上阻塞。

## API 概览

### 类型与错误

| 类型 | 字段 / 用途 |
| :--- | :--- |
| `IoValue` | `Null`、`Bool(Bool)`、`Int(I64)`、`Float(F64)`、`Str(String)`、`Arr(List[IoValue])`、`Obj(List[IoEntry])`、`Binary(List[U8])` |
| `IoEntry` | `key: String`、`val: IoValue`（有序对象条目） |
| `SioPacketKind` | `Connect=0`、`Disconnect=1`、`Event=2`、`Ack=3`、`ConnectError=4`、`BinaryEvent=5`、`BinaryAck=6` |
| `SioPacket` | `kind`、`nsp`、`ackId: ?U64`、`data: IoValue` |
| `SocketIoOptions` | 默认值与严格范围校验（见下表） |
| `SocketIoError` | `kind: SocketIoErrorKind`、`message: String`；`New`，`ToString()` → `"socket-io: " + message` |
| `SocketIoOutput` | `SocketConnected{socket,sid,nsp,auth}`、`Event{socket,nsp,event,args,ackId}`、`Ack{socket,nsp,ackId,args}`、`AckTimeout{socket,nsp,ackId}`、`Disconnected{socket,nsp,reason}`、`ConnectRejected{socket,nsp,message}` |

### JSON 与包编解码

| 函数 | 用途 |
| :--- | :--- |
| `ParseJson(s, maxDepth) -> IoValue ! SocketIoError` | 基于 `std.json.ParseWith` 的严格 RFC 8259 解析（`allowDuplicateKeys: false`）；错误为 `BadJson`，message 形如 `"iojson: <原因> at offset <n>"` |
| `StringifyJson(v) -> String ! SocketIoError` | 保序紧凑 `IoValue` 序列化；拒绝 `Binary` 与非有限浮点 |
| `FormatFloatJson(v) -> String ! SocketIoError` | 确定性浮点格式化（15 位有效数字；`[1e-6, 1e21)` 定点，其余科学计数；不使用 `F64.ToString` 与 `Sqrt`） |
| `EncodeSioPacket(p) -> struct(String, List[List[U8]]) ! SocketIoError` | 编码文本包 + 按顺序收集二进制附件（递归抽离占位符） |
| `DecodeSioPacket(text, attachments, maxAttachments, maxDepth) -> SioPacket ! SocketIoError` | 解码、校验语法/形状/上限、按占位符重建 `Binary`，拒绝未使用附件 |

### 核心状态机（`SocketIoCore`）

| 方法 | 用途 |
| :--- | :--- |
| `New(opts)` | 校验选项；默认注册 `"/"` 命名空间 |
| `RegisterNamespace(nsp)` | 注册命名空间（已存在无操作；超过 `maxNamespaces` → `Limit`；名称以 `/` 开头、不含 `,`、长度 1..128） |
| `HandleEngineEvent(ev, nowMs)` | 处理一个 `engine_io` 事件并返回 `List<SocketIoOutput>`；命令累积到内部队列 |
| `Tick(nowMs)` | 为到期的 pending ack 输出 `AckTimeout` |
| `Accept(socket)` / `Reject(socket, message)` | `requireAccept = true` 时接受/拒绝挂起连接 |
| `Join(socket, room)` / `Leave(socket, room)` | 房间成员管理（超限报错；Leave 幂等） |
| `Emit(socket, event, args)` | 向单个已连接 socket 发送事件（载荷含 `Binary` 自动用 `BinaryEvent`） |
| `EmitWithAck(socket, event, args, timeoutMs, nowMs)` | 发送带新 ack id 的事件并登记超时；返回 `U64` ack id |
| `AckBack(socket, ackId, args)` | 回复对端发起的 EVENT ack（`Ack`/`BinaryAck`，原样回显 ack id） |
| `EmitToRoom(room, event, args)` | 向房间所有已连接成员广播（纯文本事件按命名空间只编码一次并发出单条 `EngineIoCommand.BroadcastText`；二进制事件按会话顺序发 `SendText` + `SendBinary`） |
| `EmitToNamespace(nsp, event, args)` | 向命名空间所有已连接 socket 广播，纯文本事件发出单条 `EngineIoCommand.BroadcastText`（未注册 → `UnknownNamespace`） |
| `Disconnect(socket)` | 发送该命名空间的 Socket.IO `DISCONNECT` 包并移除 socket |
| `DisconnectEngine(socket, reason)` | 发送 `EngineIoCommand.CloseSession` 并移除该 engine session 所有命名空间 socket |
| `TakeEngineCommands()` / `TakeOutputs()` | 取走待发命令 / 直接调用产生的输出 |
| `SocketCount()` / `RoomCount()` / `SocketSid(id)` / `SocketNamespace(id)` / `BadPacketCount()` | 诊断与查询 |

### 高层服务端（`SocketIoServer`）

在支持 `HAS_NET && HAS_THREADS` 的目标上可用。回调类型：
- `SioConnectHandler = (SocketIoServer, I64, String, String) -> Unit`（`srv, socketId, sid, nsp`）
- `SioEventHandler = (SocketIoServer, I64, List[IoValue]) -> Unit`
- `SioDisconnectHandler = (SocketIoServer, I64, String) -> Unit`

| 方法 | 用途 |
| :--- | :--- |
| `New(eioOpts, sioOpts)` | 创建由 `EngineIoServer` 与 `SocketIoCore` 驱动的服务端 |
| `OnConnect(handler)` / `On(event, handler)` / `OnDisconnect(handler)` | 注册回调（在内部锁外执行，支持链式调用） |
| `Join(socket, room)` / `Leave(socket, room)` | 房间成员管理（回调内可安全重入） |
| `Emit(socket, event, args)` | 向单个 socket 发送事件（回调内可安全重入） |
| `ToRoom(room, event, args)` | 纯文本事件通过单条 `BroadcastText` 向房间广播 |
| `Broadcast(nsp, event, args)` | 纯文本事件通过单条 `BroadcastText` 向命名空间广播 |
| `Listen(host, port)` / `ListenTls(host, port, cfg)` | 绑定明文 HTTP/WS 或原生 `std.tls` HTTPS/WSS 监听 |
| `Start()` / `Port()` / `Close()` | 启动事件泵协程、获取监听端口、幂等关闭 |

### 选项（`SocketIoOptions`）

| 字段 | 默认值 | 校验 |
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
| `requireAccept` | `false` | 为 `true` 时 CONNECT 需等待 `Accept`/`Reject` |

非法选项返回 `Err(SocketIoError.New(.InvalidConfig, "option <字段名>: <原因>"))`。

## 线格式示例（S-4）

`EncodeSioPacket` 输出 `<type>[<attachments>-][<nsp>,][<ackId>][JSON]`：

| 包 | 文本 | 附件 |
| :--- | :--- | :--- |
| CONNECT `/`（无 data） | `0` | — |
| CONNECT `/admin` `{"token":"123"}` | `0/admin,{"token":"123"}` | — |
| CONNECT 响应 `/` `{"sid":"abc"}` | `0{"sid":"abc"}` | — |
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

说明：
- `Event`/`Ack` 载荷含 `Binary` 时自动升级为 `BinaryEvent`/`BinaryAck`；显式二进制类型但无二进制载荷 → 报错。
- `AckBack(socket, ackId, args)` 原样回显 `ackId`（例如 ackId `1` → `31["ok"]`），与 `socket.io-client` 回调匹配规则一致。
- 二进制包必须声明附件数 `1..maxAttachments`（`50-...`、`5-...` 均拒绝）；声明数必须与传入附件数一致，且每个附件都必须被占位符引用。
- 入站二进制事件/ack 跨多条 engine-io 消息装配（`BinaryEvent`/`BinaryAck` 文本 + N 条 `MessageBinary`）；未收齐前遇到新的非二进制文本包、或缺少附件的 `MessageBinary` 都会计入 `BadPacketCount` 并丢弃挂起状态。

## IoValue / JSON 限制

JSON 层构建在 `std.json.ParseWith`（严格 RFC 8259）+ `IoValue` 递归转换之上，序列化为保序 `IoValue` 写入器 + 确定性浮点格式化（`0.1.6` 已优化为分块 `WriteJsonString` 直写 builder）。

- **严格解析**：拒绝重复键、尾随字符、注释、单引号、`NaN`/`Infinity`、前导 0、`"1."`、`".5"`、未转义控制字符、非法转义、孤立 UTF-16 代理项、字符串内非法 UTF-8 以及超过 `maxDepth` 的嵌套。`1e999` 返回 `"iojson: number out of range at offset 0"`。
- **深度**：`std.json` 按容器层数计数；`maxJsonDepth = 64` 允许 64 层容器、拒绝第 65 层（默认测试）；`maxDepth = 1` 允许一层容器。
- **数字**：可放进 `I64` 的整数为 `Int`；含小数点/指数或溢出的字面量为 `Float`（非有限结果拒绝）。编码按 15 位有效数字、最后一位 `+0.5 floor` 四舍五入；非最短往返格式，不支持 `BigInt`。
- **对象键顺序**：调用方构造的 `IoValue.Obj(List[IoEntry])` 在编码与占位符遍历时保持列表顺序。**解码**时 `std.json` 用哈希 `Map` 表示对象，因此解码出的 `Obj` 条目顺序为 `std.json` Map 迭代顺序而非源文本顺序；语义往返保持一致，重新编码会按遍历顺序重新编号占位符。这是旧 S-3 键顺序预期与顶层 `std.json.ParseWith` 契约之间的诚实收敛说明。
- **与旧 S-3 的行为差异（有意）**：重复键被拒绝（严格模式）、JSON 字符串内的 UTF-8 会被校验、`-0` 解析为 `Int 0`、深度按 `std.json` 容器计数。
- **二进制**：`IoValue.Binary` 仅允许出现在 EVENT/ACK 载荷中；直接序列化 `Binary` 或放入 CONNECT/CONNECT_ERROR/DISCONNECT 返回 `BadJson`/`BadPacket`。

## 性能基线

在 `aarch64-macos`（`Lin 0.22.0`，校验/限制始终生效；结果累加进 kept sink；100% 安全纯 Lin / 零 `unsafe`）下实测：

```bash
lin bench --opt speed --time 100ms --samples 3 .
```

| 基准 | `0.1.9` 基线 | `0.1.10` 优化后 | 变化 | B/op | allocs/op | 说明 |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `BenchEncodeDecodeEventPacket` | `1.58 us` (`292 B / 5a`) | `1.3 us` | `-15.4%` | `289 B` | `5` | 轮转 8 组多样 EVENT 包（nsp/ack），零切片解码 + 严格解析 |
| `BenchBinaryPlaceholderExtract16` | `18.34 us` (`8.1 KB / 50a`) | `14.7 us` | `-19.8%` | `4.3 KB` | `38` | 16 个嵌套 Binary：单缓冲区编码 + `U64` 位掩码占位符解码 |
| `BenchCoreRoomBroadcast100Members` | `11.00 us` (`1.5 KB / 11a`) | `3.8 us` | `-65.9%` | `1.3 KB` | `8` | 纯 Sans-IO 100 成员房间广播（直通成员遍历 + 纯文本直写快速路径） |
| `BenchFormatFloatJsonSamples` | `229.65 ns` (`16 B / 1a`) | `150.2 ns` | `-34.6%` | `16 B` | `1` | 轮转 8 个定点/科学计数浮点（双位查表 + 指数分支剪枝） |
| `BenchJsonParseStringifyRoundTrip` | `2.64 us` (`822 B / 10a`) | `2.3 us` | `-13.2%` | `748 B` | `10` | 4 篇嵌套 JSON 文档直通解析 + 序列化 |

`0.1.10` 核心优化：
- `DecodeSioPacket` / `ScanSioHeader` 零切片快速路径（`TryFastParseJsonAt` / `TryFastParseJsonWithBinaryAt`）叠加 `U64` 位掩码占位符追踪（64 附件以内零 `used` 堆分配）。
- `EncodeSioPacket` 单缓冲区二进制编码（`CountIoBinaries` 预估附件列表与头+体 `StringBuilder` 容量，消除中间 `bodyStr` 拷贝）。
- 房间/命名空间成员缓存 `RoomMember` / `engineSession` 并新增 `EncodeTextEventPacket` 快速路径，消除广播热路径上 100 次 `sockets.Get` 查询与 `BuildEventData` 拷贝。
- `@NoGC` `FormatFloatIntoBuf` 双位 `DIGIT_PAIRS` 提取与分半指数缩放，配合 `@Cold` 错误路径与紧凑 JSON 快速 `SkipWs`。

## 测试与互通

- **Layer 1（功能/标准向量）**：`iojson_test.lin` 覆盖 S-3 解析/序列化/浮点 golden 向量、深度限制、严格拒绝矩阵、随机往返（seed 3）、非法 UTF-8；`packet_test.lin` 覆盖 S-4 golden 编解码表、嵌套二进制往返与完整拒绝矩阵；`core_test.lin` 覆盖默认/自定义命名空间连接、认证、未知命名空间、`requireAccept` 接受/拒绝、首包非 CONNECT 协议关闭、事件/ack 往返、服务端 `EmitWithAck` 超时、二进制装配与乱序清理、房间加入/离开/广播、房间/socket/命名空间上限、断开清理、命名空间隔离、engine 断开清理与选项边界。
- **Layer 2（对抗）**：重复键、畸形 JSON/包、非法 base64/polling、超限包洪泛（`TestStressOversizedAndBackpressureProtection`）、超大入站文本/二进制与附件累计字节预算、未使用/不匹配二进制附件、ack id > 2^53-1、命名空间/房间/事件/参数边界、5,000 条随机 `MessageText` fuzz（`TestFuzzHandleEngineEvent`，seed 9）并在 fuzz 后断言核心仍可用。
- **Layer 3（压测与并发）**：
  - `TestStressSocketIoRoomBroadcastAndAck`（纯 Sans-IO 单 owner 核心模拟 6 客户端）：6 个客户端加入 3 个房间，触发 1,000 条房间广播 + 100 条带 ack 回调消息，并混入超大/畸形/无挂起二进制的恶意包；断言精确 6,100 条合法命令 100% 送达、100 条 Ack 输出、`badPackets` 受控增长、房间/ack 清理，并通过 `--race`。
  - `TestStressBoundedRoomFanout`（200 轮 × 6 成员）、`TestStressIntegrationConcurrentClients`（6 个真实并发 WebSocket 客户端经 `EngineIoServer` + pump 进行 join 与每客户端 20 次 ack 回调 echo）、以及下列集成测试。`lin test --no-cache --race .` 42 个测试全绿。
  - 背压与防 OOM：核心对入站文本与累计二进制附件字节执行 `maxPacketBytes`，并限制 `maxAttachments`、`maxArgs`、`maxEventNameLen`、`maxJsonDepth`；出站编码在发送任何命令前校验 text+附件总字节；`EmitWithAck` 编码失败不消耗 ack id。传输层队列溢出由 `engine-io` 的有界通道负责；调用方每轮排空 `TakeEngineCommands()`/`TakeOutputs()`，并在 `TrySend` `.Full` 时重试或做有界丢弃。
- **Layer 4（基准）**：`socket_io_bench_test.lin` 含上述 5 个 `@Bench`。
- **集成（`integration_test.lin`）**：`TestIntegrationConnectEventAckBinary`（WS 直连：CONNECT 响应、event ack 回显、二进制事件往返）、`TestIntegrationPollingTransport`（原始 HTTP polling CONNECT/EVENT/ACK）、`TestIntegrationUpgradeThenEvent`（polling 握手 → WebSocket probe/upgrade → CONNECT/EVENT）、`TestStressIntegrationConcurrentClients`。
- **Node 互通（`interop/`）**：`socket.io-client@4.8.1`，`node interop/run.mjs` 断言默认命名空间 auth `ok` 连接、`welcome` 与二进制 `bin`、`echo` ack、`binin`→`binout`、双客户端加入房间并收到广播、`/admin` 的 `admin_welcome` 与 `who` ack、错误 auth 的 `connect_error`（`"Not authorized"`）、`quit` 触发 disconnect 且 reason 为 `"io server disconnect"`，最终打印 `INTEROP OK`。
  - 忠实性说明：核心 `DisconnectEngine` 按 S-5 只发送 `CloseSession` 关闭 Engine.IO 会话（不额外发 Socket.IO 包）。为满足 S-7 断言 `quit` 在 `socket.io-client` 得到 `"io server disconnect"`，互通服务端先发协议级命名空间 `DISCONNECT`（`core.Disconnect`），再为同一 engine session 转发 `CloseSession`，使命名空间断开原因与引擎关闭同时成立。本地互通证据：`INTEROP OK`（退出码 0）。

```bash
lin fmt --check .
lin check --deny-warnings .
lin test --no-cache .
lin test --no-cache --race .
lin bench . --samples 5 --time 200ms
node interop/run.mjs
```

## 已知限制

- **依赖别名**：本包通过别名 `engine_io` 依赖 `lin-community/engine-io >=0.1.4`（`engine_io = { pkg = "lin-community/engine-io", version = ">=0.1.4" }`），因为 Lin 导入名不允许连字符；`lin.lock` 固定注册表解析出的提交。
- 仅服务端：不实现 Socket.IO 客户端、无 Redis/集群 adapter、无连接状态恢复、无自定义 parser 钩子、无 `json-strict` 适配层、不负责 Engine.IO 握手（由 `engine-io` 负责）。原生 TLS 1.3 通过 `SocketIoServer.ListenTls` 支持。
- 单进程：房间、命名空间、socket 与 pending ack 都在单个 Sans-IO `SocketIoCore` 内；横向扩展需外部 adapter（未提供）。
- 事件队列不在 `SocketIoCore` 内：调用方必须排空 `TakeEngineCommands()`、`TakeOutputs()` 及 `Tick()` 返回值；`engine-io` 提供有界事件/命令通道并在满时上报丢弃计数。
- 命名空间名必须以 `/` 开头（默认 `"/"`）、不得含 `,`、长度 1..128 字节；房间名受 `maxRoomNameLen` 限制；事件名 1..`maxEventNameLen`；参数个数 `<= maxArgs`。
- JSON 限制：解析使用严格 `std.json.ParseWith`；解码对象键顺序为 `std.json` Map 迭代顺序（非源文本顺序）；浮点按 15 位有效数字格式化（非最短往返）并拒绝非有限值；无 `BigInt`；`Binary` 仅允许在 EVENT/ACK 载荷中；编码深度守卫 256，选项校验将解码 `maxJsonDepth` 上限限制为 128。
- 互通可运行入口为 `src/interop_server.lin`（`lin run src -- --port 0`），因为 `interop/` 子目录文件无法导入当前包模块；`interop/server.lin` 为说明存根，`interop/run.mjs` 启动可用入口。
- CI 不自动挂 `macos-latest`；标准矩阵为 Ubuntu + Windows，跟踪稳定 Lin 发布通道（`>=0.22.0`）。

## 许可证

Apache-2.0
