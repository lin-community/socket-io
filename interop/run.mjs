import { spawn, spawnSync } from "node:child_process";
import path from "node:path";
import process from "node:process";

const root = path.resolve(import.meta.dirname, "..");
const linHome = process.env.LIN_HOME || "";
const linBin = linHome
  ? path.join(linHome, "bin", process.platform === "win32" ? "lin.exe" : "lin")
  : "lin";

function killTree(child) {
  if (!child || child.pid === undefined) return;
  try {
    if (process.platform === "win32") {
      spawnSync("taskkill", ["/pid", String(child.pid), "/T", "/F"], { stdio: "ignore" });
    } else {
      process.kill(-child.pid, "SIGKILL");
    }
  } catch {
    try {
      child.kill("SIGKILL");
    } catch {}
  }
}

function startServer() {
  return new Promise((resolve, reject) => {
    const child = spawn(
      linBin,
      ["run", "src", "--", "--port", "0"],
      {
        cwd: root,
        env: process.env,
        stdio: ["ignore", "pipe", "pipe"],
        detached: process.platform !== "win32",
      },
    );
    let stdout = "";
    let stderr = "";
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        killTree(child);
        reject(new Error(`timed out waiting for server port; stderr=${stderr}`));
      }
    }, 60000);
    child.stdout.on("data", (chunk) => {
      stdout += chunk.toString();
      const nl = stdout.indexOf("\n");
      if (!settled && nl >= 0) {
        const line = stdout.slice(0, nl).replace(/\r$/, "").trim();
        const port = Number.parseInt(line, 10);
        if (Number.isInteger(port) && port > 0) {
          settled = true;
          clearTimeout(timer);
          child.stdout.removeAllListeners("data");
          resolve({ child, port });
        }
      }
    });
    child.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });
    child.on("exit", (code) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`server exited before printing port (code ${code}): ${stderr}`));
      }
    });
  });
}

async function main() {
  const { child, port } = await startServer();
  let code = 1;
  try {
    const client = spawn(process.execPath, [path.join(root, "interop", "client.mjs"), String(port)], {
      cwd: root,
      env: process.env,
      stdio: "inherit",
    });
    code = await new Promise((resolve) => {
      client.on("exit", (c) => resolve(c ?? 1));
    });
  } finally {
    killTree(child);
  }
  process.exit(code);
}

main().catch((err) => {
  console.error(err?.stack || String(err));
  process.exit(1);
});
