# Shared JSON Store With Leader Election

This project starts five separate Node.js services that maintain one replicated JSON object. The services implement leader election, heartbeats, log replication, majority commit, request forwarding, and failover directly with Node's built-in modules only.

## What is implemented

- Five independent services that share one replicated JSON object.
- A Raft-style election process with randomized timeouts and heartbeats.
- A single leader that coordinates writes and serves linearizable reads by first confirming a majority quorum.
- Majority-based commit rules so updates are applied only after a majority replicate the log entry.
- Automatic request forwarding from followers to the current leader.
- Persistent per-node state in `data/node-<id>.json` so restarted nodes can catch back up.
- An interactive cluster manager that can stop and restart nodes to demonstrate failover.

## Files

- `service.js`: the service implementation.
- `cluster.js`: launches and manages five services.
- `client.js`: simple CLI for reads and updates.

## Run

```bash
cd "WEB DEV/System_design/raft"
npm start
```

Cluster ports:

- Node 1: `4101`
- Node 2: `4102`
- Node 3: `4103`
- Node 4: `4104`
- Node 5: `4105`

Useful cluster commands once `npm start` is running:

- `status`
- `kill 3`
- `start 3`
- `restart 3`
- `ports`
- `exit`

## Client examples

Read the shared JSON:

```bash
node client.js get
```

Set one field:

```bash
node client.js set counter 1
```

Merge an object:

```bash
node client.js merge "{\"name\":\"raft\",\"enabled\":true}"
```

Delete one field:

```bash
node client.js delete counter
```

Replace the entire JSON object:

```bash
node client.js replace "{\"users\":5,\"region\":\"kz\"}"
```

Inspect a specific service:

```bash
node client.js status 4104
```

## How failover works

1. One service becomes leader after winning a majority of votes.
2. The leader sends heartbeats and replicates log entries to followers.
3. Followers reset their election timers whenever they hear from the leader.
4. If the leader stops, followers time out and start a new election.
5. A new leader takes over as soon as it wins a majority, and clients can continue reading and writing through any service endpoint.

The system stays available for reads and writes as long as at least three of the five services are running and able to communicate.
