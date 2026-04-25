"use strict";

const { spawn } = require("child_process");
const path = require("path");
const readline = require("readline");

const NODE_COUNT = 5;
const BASE_PORT = 4100;
const HOST = "127.0.0.1";

const cluster = Array.from({ length: NODE_COUNT }, (_, index) => ({
  id: String(index + 1),
  host: HOST,
  port: BASE_PORT + index + 1
}));

const children = new Map();

function servicePath() {
  return path.join(__dirname, "service.js");
}

function startNode(nodeId) {
  const node = cluster.find((item) => item.id === String(nodeId));
  if (!node) {
    console.log(`Unknown node ${nodeId}`);
    return;
  }

  if (children.has(node.id)) {
    console.log(`Node ${node.id} is already running.`);
    return;
  }

  const child = spawn(process.execPath, [servicePath()], {
    cwd: __dirname,
    env: {
      ...process.env,
      NODE_ID: node.id,
      CLUSTER_CONFIG: JSON.stringify(cluster)
    },
    stdio: ["ignore", "pipe", "pipe"]
  });

  child.stdout.on("data", (chunk) => {
    process.stdout.write(`[service ${node.id}] ${chunk}`);
  });

  child.stderr.on("data", (chunk) => {
    process.stderr.write(`[service ${node.id}] ${chunk}`);
  });

  child.on("exit", (code, signal) => {
    children.delete(node.id);
    console.log(`[cluster] node ${node.id} exited (${signal || code})`);
  });

  children.set(node.id, child);
  console.log(`[cluster] started node ${node.id} on port ${node.port}`);
}

function stopNode(nodeId) {
  const child = children.get(String(nodeId));
  if (!child) {
    console.log(`Node ${nodeId} is not running.`);
    return;
  }

  child.kill("SIGTERM");
}

function restartNode(nodeId) {
  stopNode(nodeId);
  setTimeout(() => startNode(nodeId), 500);
}

function printHelp() {
  console.log("Commands:");
  console.log("  status           Show running nodes");
  console.log("  kill <id>        Stop one node");
  console.log("  start <id>       Start one node");
  console.log("  restart <id>     Restart one node");
  console.log("  ports            Show cluster ports");
  console.log("  exit             Stop all nodes and quit");
}

function printStatus() {
  const running = cluster.map((node) => ({
    node: node.id,
    port: node.port,
    running: children.has(node.id)
  }));

  console.table(running);
}

function stopAll() {
  for (const nodeId of [...children.keys()]) {
    stopNode(nodeId);
  }
}

function runInteractiveShell() {
  printHelp();
  printStatus();

  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
  });

  rl.on("line", (line) => {
    const [command, nodeId] = line.trim().split(/\s+/);

    if (command === "status") {
      printStatus();
      return;
    }

    if (command === "kill") {
      stopNode(nodeId);
      return;
    }

    if (command === "start") {
      startNode(nodeId);
      return;
    }

    if (command === "restart") {
      restartNode(nodeId);
      return;
    }

    if (command === "ports") {
      console.table(cluster);
      return;
    }

    if (command === "exit") {
      rl.close();
      stopAll();
      return;
    }

    printHelp();
  });

  rl.on("close", () => {
    stopAll();
    process.exit(0);
  });
}

for (const node of cluster) {
  startNode(node.id);
}

runInteractiveShell();
