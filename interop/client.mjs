import process from "node:process";
import { io } from "socket.io-client";

const port = Number.parseInt(process.argv[2] || "0", 10);
if (!port) {
  console.error("missing port argument");
  process.exit(1);
}

let finished = false;
let failed = false;
const sockets = [];

function fail(msg) {
  if (!finished) {
    failed = true;
    finished = true;
    console.error("INTEROP FAIL:", msg);
    for (const s of sockets) {
      try {
        s.disconnect();
      } catch {}
    }
    setTimeout(() => process.exit(1), 50);
  }
}

function pass() {
  if (!finished && !failed) {
    finished = true;
    console.log("INTEROP OK");
    for (const s of sockets) {
      try {
        s.disconnect();
      } catch {}
    }
    setTimeout(() => process.exit(0), 20);
  }
}

const totalTimer = setTimeout(() => fail("overall timeout (30s)"), 30000);

function assert(cond, msg) {
  if (!cond) fail(msg);
  return !!cond;
}

function toBytes(data) {
  if (data instanceof Uint8Array) return Array.from(data);
  if (ArrayBuffer.isView(data)) return Array.from(new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
  if (data instanceof ArrayBuffer) return Array.from(new Uint8Array(data));
  if (Array.isArray(data)) return data;
  return [];
}

function bytesEqual(data, expected) {
  const u8 = toBytes(data);
  if (u8.length !== expected.length) return false;
  for (let i = 0; i < expected.length; i++) {
    if (u8[i] !== expected[i]) return false;
  }
  return true;
}

function makeSocket(nsp, opts = {}) {
  const url = `http://127.0.0.1:${port}${nsp}`;
  const s = io(url, {
    path: "/socket.io/",
    transports: ["polling", "websocket"],
    upgrade: true,
    reconnection: false,
    forceNew: true,
    timeout: 5000,
    ...opts,
  });
  sockets.push(s);
  return s;
}

function waitEvent(socket, event, timeoutMs = 5000, pred = () => true) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      socket.off(event, handler);
      reject(new Error(`timeout waiting for event '${event}'`));
    }, timeoutMs);
    function handler(...args) {
      if (!pred(...args)) return;
      clearTimeout(timer);
      socket.off(event, handler);
      resolve(args.length <= 1 ? args[0] : args);
    }
    socket.on(event, handler);
  });
}

function waitAck(socket, event, args, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout waiting for ack of '${event}'`)), timeoutMs);
    socket.emit(event, ...args, (...resp) => {
      clearTimeout(timer);
      resolve(resp.length <= 1 ? resp[0] : resp);
    });
  });
}

function waitConnect(socket, timeoutMs = 5000) {
  if (socket.connected) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      cleanup();
      reject(new Error("timeout waiting for connect"));
    }, timeoutMs);
    function onConnect() {
      cleanup();
      resolve();
    }
    function onError(err) {
      cleanup();
      reject(new Error(`connect_error: ${err?.message || String(err)}`));
    }
    function cleanup() {
      clearTimeout(timer);
      socket.off("connect", onConnect);
      socket.off("connect_error", onError);
    }
    socket.on("connect", onConnect);
    socket.on("connect_error", onError);
  });
}

async function main() {
  // 1. Default namespace connect + welcome + bin.
  const a = makeSocket("", { auth: { token: "ok" } });
  const aWelcomeP = waitEvent(a, "welcome");
  const aBinP = waitEvent(a, "bin");
  await waitConnect(a);
  assert(typeof a.id === "string" && a.id.length === 20, `default socket.id must be 20 chars, got ${a.id}`);
  const welcome = await aWelcomeP;
  assert(welcome === `hello ${a.id}`, `welcome payload mismatch: ${welcome}`);
  const binData = await aBinP;
  assert(bytesEqual(binData, [1, 2, 3, 4]), `bin payload mismatch: ${JSON.stringify(toBytes(binData))}`);

  // 2. echo with ack.
  const echoResp = await waitAck(a, "echo", ["abc"]);
  assert(echoResp === "abc", `echo ack mismatch: ${echoResp}`);

  // 3. binary in -> binary out event.
  const binoutP = waitEvent(a, "binout");
  a.emit("binin", Buffer.from([5, 6, 7]));
  const binout = await binoutP;
  assert(bytesEqual(binout, [5, 6, 7]), `binout payload mismatch: ${JSON.stringify(toBytes(binout))}`);

  // 4. Rooms: two clients join room1, A broadcasts roommsg, both receive.
  const aJoinedP = waitEvent(a, "joined");
  a.emit("join", "room1");
  const aJoined = await aJoinedP;
  assert(aJoined === "room1", `A joined payload mismatch: ${aJoined}`);

  const b = makeSocket("", { auth: { token: "ok" } });
  const bWelcomeP = waitEvent(b, "welcome");
  const bBinP = waitEvent(b, "bin");
  await waitConnect(b);
  await bWelcomeP;
  await bBinP;
  const bJoinedP = waitEvent(b, "joined");
  b.emit("join", "room1");
  const bJoined = await bJoinedP;
  assert(bJoined === "room1", `B joined payload mismatch: ${bJoined}`);

  const aRoomP = waitEvent(a, "room");
  const bRoomP = waitEvent(b, "room");
  a.emit("roommsg", "hey");
  const aRoom = await aRoomP;
  const bRoom = await bRoomP;
  assert(aRoom === "hey", `A room payload mismatch: ${aRoom}`);
  assert(bRoom === "hey", `B room payload mismatch: ${bRoom}`);

  // 5. Custom namespace /admin: admin_welcome + who ack.
  const admin = makeSocket("/admin", { auth: { token: "ok" } });
  const adminWelcomeP = waitEvent(admin, "admin_welcome");
  await waitConnect(admin);
  await adminWelcomeP;
  assert(typeof admin.id === "string" && admin.id.length === 20, `/admin socket.id must be 20 chars, got ${admin.id}`);
  const whoResp = await waitAck(admin, "who", []);
  assert(whoResp === `admin:${admin.id}`, `who ack mismatch: ${whoResp}`);

  // 6. Wrong auth token -> connect_error with exact message.
  const bad = makeSocket("", { auth: { token: "bad" } });
  const badErr = await waitEvent(bad, "connect_error");
  assert((badErr?.message || String(badErr)) === "Not authorized", `bad auth error mismatch: ${badErr?.message || badErr}`);

  // 7. quit -> disconnect with server-side namespace disconnect reason.
  const aDiscP = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("timeout waiting for disconnect after quit")), 5000);
    a.once("disconnect", (reason) => {
      clearTimeout(timer);
      resolve(reason);
    });
  });
  a.emit("quit");
  const reason = await aDiscP;
  assert(reason === "io server disconnect", `disconnect reason mismatch: ${reason}`);

  // 8. Done.
  clearTimeout(totalTimer);
  pass();
}

main().catch((err) => {
  fail(err?.stack || String(err));
});
