"use strict";

const fs = require("fs");
const http = require("http");
const path = require("path");

const DEFAULT_HOST = "127.0.0.1";
const HEARTBEAT_INTERVAL_MS = 500;
const ELECTION_TIMEOUT_MIN_MS = 1500;
const ELECTION_TIMEOUT_MAX_MS = 3000;
const CLIENT_TIMEOUT_MS = 5000;
const RPC_TIMEOUT_MS = 1200;

function parseJsonBody(req) {
  return new Promise((resolve, reject) => {
    let body = "";

    req.on("data", (chunk) => {
      body += chunk.toString("utf8");
      if (body.length > 1024 * 1024) {
        reject(new Error("Request body too large."));
        req.destroy();
      }
    });

    req.on("end", () => {
      if (!body) {
        resolve({});
        return;
      }

      try {
        resolve(JSON.parse(body));
      } catch (error) {
        reject(new Error("Invalid JSON request body."));
      }
    });

    req.on("error", reject);
  });
}

function sendJsonRequest(target, method, requestPath, payload, timeoutMs = RPC_TIMEOUT_MS) {
  return new Promise((resolve, reject) => {
    const normalizedMethod = method.toUpperCase();
    const requestBody =
      normalizedMethod === "GET" || normalizedMethod === "HEAD" ? null : JSON.stringify(payload || {});
    const request = http.request(
      {
        host: target.host,
        port: target.port,
        path: requestPath,
        method: normalizedMethod,
        headers: {
          "Content-Type": "application/json"
        },
        timeout: timeoutMs
      },
      (response) => {
        let body = "";

        response.on("data", (chunk) => {
          body += chunk.toString("utf8");
        });

        response.on("end", () => {
          try {
            const parsed = body ? JSON.parse(body) : {};
            resolve({
              statusCode: response.statusCode || 500,
              body: parsed
            });
          } catch (error) {
            reject(new Error(`Invalid JSON response from ${target.id || target.port}.`));
          }
        });
      }
    );

    request.on("timeout", () => {
      request.destroy(new Error("Request timed out."));
    });

    request.on("error", reject);
    if (requestBody !== null) {
      request.write(requestBody);
    }
    request.end();
  });
}

class RaftNode {
  constructor(config) {
    this.id = String(config.id);
    this.host = config.host || DEFAULT_HOST;
    this.port = Number(config.port);
    this.peers = config.peers || [];
    this.totalNodes = this.peers.length + 1;
    this.majority = Math.floor(this.totalNodes / 2) + 1;

    this.dataDir = config.dataDir;
    this.dataFile = path.join(this.dataDir, `node-${this.id}.json`);

    this.server = null;
    this.electionTimer = null;
    this.heartbeatTimer = null;
    this.pendingCommits = new Map();
    this.state = "follower";
    this.currentTerm = 0;
    this.votedFor = null;
    this.log = [];
    this.commitIndex = -1;
    this.lastApplied = -1;
    this.sharedState = {};
    this.leaderId = null;
    this.nextIndex = {};
    this.matchIndex = {};
    this.lastKnownLeaderContact = 0;
    this.shuttingDown = false;

    this.loadPersistentState();
    this.applyCommittedEntries();
  }

  loadPersistentState() {
    fs.mkdirSync(this.dataDir, { recursive: true });

    if (!fs.existsSync(this.dataFile)) {
      this.persistState();
      return;
    }

    const raw = fs.readFileSync(this.dataFile, "utf8");
    if (!raw.trim()) {
      return;
    }

    const saved = JSON.parse(raw);
    this.currentTerm = saved.currentTerm || 0;
    this.votedFor = saved.votedFor || null;
    this.log = Array.isArray(saved.log) ? saved.log : [];
    this.commitIndex = Number.isInteger(saved.commitIndex) ? saved.commitIndex : -1;
    this.lastApplied = Number.isInteger(saved.lastApplied) ? saved.lastApplied : -1;
    this.sharedState = saved.sharedState && typeof saved.sharedState === "object" ? saved.sharedState : {};
  }

  persistState() {
    fs.mkdirSync(this.dataDir, { recursive: true });

    const snapshot = {
      currentTerm: this.currentTerm,
      votedFor: this.votedFor,
      log: this.log,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      sharedState: this.sharedState
    };

    fs.writeFileSync(this.dataFile, `${JSON.stringify(snapshot, null, 2)}\n`, "utf8");
  }

  logMessage(message) {
    const prefix = `[node ${this.id} | term ${this.currentTerm} | ${this.state}]`;
    console.log(`${prefix} ${message}`);
  }

  getLastLogIndex() {
    return this.log.length - 1;
  }

  getLastLogTerm() {
    const lastIndex = this.getLastLogIndex();
    return lastIndex >= 0 ? this.log[lastIndex].term : 0;
  }

  getPeerById(id) {
    return this.peers.find((peer) => peer.id === String(id)) || null;
  }

  async discoverLeader() {
    const candidates = [this.getPeerById(this.leaderId), ...this.peers].filter(Boolean);
    const tried = new Set();

    for (const peer of candidates) {
      if (tried.has(peer.id)) {
        continue;
      }
      tried.add(peer.id);

      try {
        const response = await sendJsonRequest(peer, "GET", "/status", null);
        if (response.statusCode !== 200 || !response.body || !response.body.ok) {
          continue;
        }

        if (response.body.role === "leader") {
          this.leaderId = response.body.nodeId;
          return peer;
        }

        if (response.body.leaderId) {
          const leader = this.getPeerById(response.body.leaderId);
          if (leader) {
            this.leaderId = leader.id;
            return leader;
          }
        }
      } catch (error) {
        continue;
      }
    }

    return null;
  }

  randomElectionTimeout() {
    const span = ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS;
    return ELECTION_TIMEOUT_MIN_MS + Math.floor(Math.random() * span);
  }

  resetElectionTimer() {
    if (this.shuttingDown) {
      return;
    }

    clearTimeout(this.electionTimer);
    this.electionTimer = setTimeout(() => {
      this.onElectionTimeout();
    }, this.randomElectionTimeout());
  }

  clearHeartbeatTimer() {
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
  }

  async start() {
    this.server = http.createServer(async (req, res) => {
      try {
        await this.route(req, res);
      } catch (error) {
        this.respond(res, 500, {
          ok: false,
          error: error.message
        });
      }
    });

    await new Promise((resolve) => {
      this.server.listen(this.port, this.host, resolve);
    });

    this.logMessage(`listening on http://${this.host}:${this.port}`);
    this.resetElectionTimer();
  }

  async stop() {
    this.shuttingDown = true;
    clearTimeout(this.electionTimer);
    this.clearHeartbeatTimer();

    for (const pending of this.pendingCommits.values()) {
      pending.reject(new Error("Node shutting down."));
    }
    this.pendingCommits.clear();

    if (this.server) {
      await new Promise((resolve) => this.server.close(resolve));
    }
  }

  async route(req, res) {
    const url = new URL(req.url, `http://${req.headers.host}`);

    if (req.method === "GET" && url.pathname === "/status") {
      this.respond(res, 200, this.buildStatusResponse());
      return;
    }

    if (req.method === "GET" && url.pathname === "/json") {
      await this.handleClientRead(req, res);
      return;
    }

    if (req.method === "POST" && url.pathname === "/json") {
      const payload = await parseJsonBody(req);
      await this.handleClientWrite(res, payload);
      return;
    }

    if (req.method === "POST" && url.pathname === "/raft/request-vote") {
      const payload = await parseJsonBody(req);
      this.respond(res, 200, this.handleRequestVote(payload));
      return;
    }

    if (req.method === "POST" && url.pathname === "/raft/append-entries") {
      const payload = await parseJsonBody(req);
      this.respond(res, 200, this.handleAppendEntries(payload));
      return;
    }

    this.respond(res, 404, {
      ok: false,
      error: "Route not found."
    });
  }

  respond(res, statusCode, payload) {
    res.statusCode = statusCode;
    res.setHeader("Content-Type", "application/json");
    res.end(`${JSON.stringify(payload, null, 2)}\n`);
  }

  buildStatusResponse() {
    return {
      ok: true,
      nodeId: this.id,
      role: this.state,
      term: this.currentTerm,
      leaderId: this.leaderId,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      logLength: this.log.length,
      sharedState: this.sharedState,
      peers: this.peers
    };
  }

  onElectionTimeout() {
    if (this.shuttingDown || this.state === "leader") {
      return;
    }

    this.startElection();
  }

  async startElection() {
    this.state = "candidate";
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.leaderId = null;
    this.persistState();
    this.resetElectionTimer();
    this.logMessage("starting election");

    let votesGranted = 1;
    const electionTerm = this.currentTerm;
    const request = {
      term: electionTerm,
      candidateId: this.id,
      lastLogIndex: this.getLastLogIndex(),
      lastLogTerm: this.getLastLogTerm()
    };

    const responses = await Promise.all(
      this.peers.map(async (peer) => {
        try {
          return await sendJsonRequest(peer, "POST", "/raft/request-vote", request);
        } catch (error) {
          return null;
        }
      })
    );

    for (const response of responses) {
      if (!response || !response.body) {
        continue;
      }

      const body = response.body;
      if (body.term > this.currentTerm) {
        this.stepDown(body.term, null);
        return;
      }

      if (this.state !== "candidate" || this.currentTerm !== electionTerm) {
        return;
      }

      if (body.voteGranted) {
        votesGranted += 1;
      }
    }

    if (this.state === "candidate" && this.currentTerm === electionTerm && votesGranted >= this.majority) {
      this.becomeLeader();
    }
  }

  becomeLeader() {
    this.state = "leader";
    this.leaderId = this.id;

    for (const peer of this.peers) {
      this.nextIndex[peer.id] = this.log.length;
      this.matchIndex[peer.id] = -1;
    }
    this.matchIndex[this.id] = this.getLastLogIndex();

    this.clearHeartbeatTimer();
    this.logMessage("became leader");
    this.sendHeartbeats();
    this.heartbeatTimer = setInterval(() => {
      this.sendHeartbeats();
    }, HEARTBEAT_INTERVAL_MS);
  }

  stepDown(newTerm, leaderId) {
    if (newTerm > this.currentTerm) {
      this.currentTerm = newTerm;
      this.votedFor = null;
    }

    if (this.state !== "follower") {
      this.logMessage("stepping down to follower");
    }

    this.state = "follower";
    this.leaderId = leaderId || null;
    this.clearHeartbeatTimer();
    this.persistState();
    this.resetElectionTimer();
  }

  isCandidateLogUpToDate(lastLogIndex, lastLogTerm) {
    const localLastTerm = this.getLastLogTerm();
    if (lastLogTerm !== localLastTerm) {
      return lastLogTerm > localLastTerm;
    }

    return lastLogIndex >= this.getLastLogIndex();
  }

  handleRequestVote(payload) {
    if (payload.term > this.currentTerm) {
      this.stepDown(payload.term, null);
    }

    let voteGranted = false;

    if (payload.term === this.currentTerm) {
      const hasNotVoted = this.votedFor === null || this.votedFor === payload.candidateId;
      const candidateUpToDate = this.isCandidateLogUpToDate(payload.lastLogIndex, payload.lastLogTerm);

      if (hasNotVoted && candidateUpToDate) {
        this.votedFor = payload.candidateId;
        this.persistState();
        voteGranted = true;
        this.resetElectionTimer();
      }
    }

    return {
      term: this.currentTerm,
      voteGranted
    };
  }

  handleAppendEntries(payload) {
    if (payload.term < this.currentTerm) {
      return {
        term: this.currentTerm,
        success: false,
        matchIndex: this.getLastLogIndex()
      };
    }

    if (payload.term > this.currentTerm || this.state !== "follower") {
      this.stepDown(payload.term, payload.leaderId);
    } else {
      this.leaderId = payload.leaderId;
      this.resetElectionTimer();
    }

    this.lastKnownLeaderContact = Date.now();

    if (payload.prevLogIndex >= 0) {
      const localEntry = this.log[payload.prevLogIndex];
      if (!localEntry || localEntry.term !== payload.prevLogTerm) {
        return {
          term: this.currentTerm,
          success: false,
          matchIndex: Math.max(-1, payload.prevLogIndex - 1)
        };
      }
    }

    let insertIndex = payload.prevLogIndex + 1;
    for (const entry of payload.entries || []) {
      const existingEntry = this.log[insertIndex];
      if (existingEntry && existingEntry.term !== entry.term) {
        this.log = this.log.slice(0, insertIndex);
      }

      if (!this.log[insertIndex]) {
        this.log.push(entry);
      }

      insertIndex += 1;
    }

    if (Number.isInteger(payload.leaderCommit) && payload.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(payload.leaderCommit, this.getLastLogIndex());
      this.applyCommittedEntries();
    }

    this.persistState();

    return {
      term: this.currentTerm,
      success: true,
      matchIndex: insertIndex - 1
    };
  }

  applyCommand(command) {
    switch (command.op) {
      case "set":
        if (typeof command.key !== "string") {
          throw new Error("set operation requires a string key.");
        }
        this.sharedState[command.key] = command.value;
        break;
      case "delete":
        if (typeof command.key !== "string") {
          throw new Error("delete operation requires a string key.");
        }
        delete this.sharedState[command.key];
        break;
      case "merge":
        if (!command.value || typeof command.value !== "object" || Array.isArray(command.value)) {
          throw new Error("merge operation requires an object value.");
        }
        this.sharedState = {
          ...this.sharedState,
          ...command.value
        };
        break;
      case "replace":
        if (!command.value || typeof command.value !== "object" || Array.isArray(command.value)) {
          throw new Error("replace operation requires an object value.");
        }
        this.sharedState = JSON.parse(JSON.stringify(command.value));
        break;
      default:
        throw new Error(`Unknown operation: ${command.op}`);
    }
  }

  applyCommittedEntries() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.log[this.lastApplied];
      this.applyCommand(entry.command);

      const pending = this.pendingCommits.get(this.lastApplied);
      if (pending) {
        pending.resolve({
          ok: true,
          index: this.lastApplied,
          term: this.currentTerm,
          leaderId: this.id,
          state: this.sharedState
        });
        this.pendingCommits.delete(this.lastApplied);
      }
    }

    this.persistState();
  }

  async replicateToPeer(peer) {
    if (this.state !== "leader") {
      return false;
    }

    const nextIndex = this.nextIndex[peer.id] ?? this.log.length;
    const prevLogIndex = nextIndex - 1;
    const prevLogTerm = prevLogIndex >= 0 ? this.log[prevLogIndex].term : 0;
    const entries = this.log.slice(nextIndex);

    try {
      const response = await sendJsonRequest(peer, "POST", "/raft/append-entries", {
        term: this.currentTerm,
        leaderId: this.id,
        prevLogIndex,
        prevLogTerm,
        entries,
        leaderCommit: this.commitIndex
      });

      const body = response.body;

      if (body.term > this.currentTerm) {
        this.stepDown(body.term, null);
        return false;
      }

      if (!body.success) {
        this.nextIndex[peer.id] = Math.max(0, nextIndex - 1);
        return false;
      }

      this.matchIndex[peer.id] = body.matchIndex;
      this.nextIndex[peer.id] = body.matchIndex + 1;
      this.updateCommitIndex();
      return true;
    } catch (error) {
      return false;
    }
  }

  updateCommitIndex() {
    if (this.state !== "leader") {
      return;
    }

    const indexes = [this.getLastLogIndex()];
    for (const peer of this.peers) {
      indexes.push(this.matchIndex[peer.id] ?? -1);
    }
    indexes.sort((left, right) => right - left);

    const candidateIndex = indexes[this.majority - 1];
    if (candidateIndex > this.commitIndex && this.log[candidateIndex] && this.log[candidateIndex].term === this.currentTerm) {
      this.commitIndex = candidateIndex;
      this.applyCommittedEntries();
    }
  }

  async sendHeartbeats() {
    if (this.state !== "leader") {
      return;
    }

    const results = await Promise.all(this.peers.map((peer) => this.replicateToPeer(peer)));
    const successes = 1 + results.filter(Boolean).length;
    if (successes >= this.majority) {
      this.lastKnownLeaderContact = Date.now();
    }
  }

  async ensureLeadershipQuorum() {
    if (this.state !== "leader") {
      throw new Error("Not the leader.");
    }

    const results = await Promise.all(this.peers.map((peer) => this.replicateToPeer(peer)));
    const successes = 1 + results.filter(Boolean).length;
    if (successes < this.majority) {
      throw new Error("Leader cannot reach a majority quorum.");
    }
  }

  async handleClientRead(req, res) {
    if (this.state !== "leader") {
      await this.forwardToLeader(req, res, null);
      return;
    }

    await this.ensureLeadershipQuorum();
    this.respond(res, 200, {
      ok: true,
      leaderId: this.id,
      term: this.currentTerm,
      state: this.sharedState
    });
  }

  validateCommand(command) {
    if (!command || typeof command !== "object") {
      throw new Error("Command body must be a JSON object.");
    }

    if (!["set", "delete", "merge", "replace"].includes(command.op)) {
      throw new Error("op must be one of: set, delete, merge, replace.");
    }
  }

  async handleClientWrite(res, command) {
    this.validateCommand(command);

    if (this.state !== "leader") {
      await this.forwardToLeader(null, res, command);
      return;
    }

    await this.ensureLeadershipQuorum();

    const entry = {
      term: this.currentTerm,
      command
    };

    this.log.push(entry);
    const index = this.getLastLogIndex();
    this.matchIndex[this.id] = index;
    this.persistState();

    const commitPromise = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingCommits.delete(index);
        reject(new Error("Commit timed out before reaching a majority."));
      }, CLIENT_TIMEOUT_MS);

      this.pendingCommits.set(index, {
        resolve: (result) => {
          clearTimeout(timer);
          resolve(result);
        },
        reject: (error) => {
          clearTimeout(timer);
          reject(error);
        }
      });
    });

    await Promise.all(this.peers.map((peer) => this.replicateToPeer(peer)));
    this.updateCommitIndex();

    const result = await commitPromise;
    this.respond(res, 200, result);
  }

  async forwardToLeader(req, res, body) {
    let leader = this.leaderId ? this.getPeerById(this.leaderId) : null;
    if (!leader) {
      leader = await this.discoverLeader();
    }

    if (!leader) {
      this.respond(res, 503, {
        ok: false,
        error: "Leader unknown. Retry after a new election finishes."
      });
      return;
    }

    const method = req ? req.method : "POST";
    const requestPath = req ? req.url : "/json";

    try {
      const response = await sendJsonRequest(leader, method, requestPath, body || {});
      if (response.statusCode === 503 && !this.shuttingDown) {
        const rediscoveredLeader = await this.discoverLeader();
        if (rediscoveredLeader && rediscoveredLeader.id !== leader.id) {
          const retried = await sendJsonRequest(rediscoveredLeader, method, requestPath, body || {});
          this.respond(res, retried.statusCode, retried.body);
          return;
        }
      }
      this.respond(res, response.statusCode, response.body);
    } catch (error) {
      this.respond(res, 503, {
        ok: false,
        error: `Unable to forward request to leader ${leader.id}.`
      });
    }
  }
}

function parseConfiguration() {
  const configText = process.env.CLUSTER_CONFIG;
  if (!configText) {
    throw new Error("CLUSTER_CONFIG environment variable is required.");
  }

  const cluster = JSON.parse(configText);
  const nodeId = String(process.env.NODE_ID);
  const self = cluster.find((node) => String(node.id) === nodeId);

  if (!self) {
    throw new Error(`Node ${nodeId} is not present in CLUSTER_CONFIG.`);
  }

  return {
    id: self.id,
    host: self.host,
    port: self.port,
    peers: cluster.filter((node) => String(node.id) !== nodeId),
    dataDir: path.join(__dirname, "data")
  };
}

async function main() {
  const config = parseConfiguration();
  const node = new RaftNode(config);

  const shutdown = async () => {
    await node.stop();
    process.exit(0);
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  await node.start();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
