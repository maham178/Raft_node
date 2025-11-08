# 🧭 Raft Consensus Algorithm (Distributed Systems)

This project implements a simplified **Raft consensus algorithm** using
**Python (asyncio + aiohttp)**.\
The Raft cluster consists of 3 nodes running inside **Docker
containers**.\
Each node participates in leader election, log replication, and fault
recovery.

------------------------------------------------------------------------

## 🧩 Project Structure

    .
    ├── raft_node.py          # Main Raft node logic (handles state, elections, log replication)
    ├── rpc_server.py         # RPC server for handling Raft communication
    ├── state_machine.py      # Simple in-memory key-value state machine
    ├── client.py             # Client to send commands to the Raft cluster
    ├── Dockerfile            # Defines how to build the raft-node image
    ├── docker-compose.yml    # Defines 3-node cluster configuration
    └── README.md             # Project documentation

------------------------------------------------------------------------

## ⚙️ Prerequisites

Ensure you have the following installed: - Python 3.11+ - Docker &
Docker Compose - aiohttp

------------------------------------------------------------------------

## 🐳 Docker Setup

### 1. Build the Docker Image

``` bash
docker build -t raft-node .
```

### 2. Start the Cluster

``` bash
docker compose up
```

  Node    Port   Container Name
  ------- ------ ----------------
  node1   8001   node1
  node2   8002   node2
  node3   8003   node3

Each node communicates over a shared Docker network `raft-net`.

------------------------------------------------------------------------

## 💻 Client Usage

Run the client to interact with the cluster:

``` bash
python client.py
```

### Commands

    set <key> <value>   → Set a key-value pair in the replicated state machine
    get <key>           → Retrieve a value
    exit                → Quit client

Example:

    > set x 10
    [OK] Command applied via http://localhost:8002
    > get x
    [OK] Command applied via http://localhost:8002

------------------------------------------------------------------------

## 🔍 Logs & Management

View node logs:

``` bash
docker logs node1
docker logs node2
docker logs node3
```

Stop all nodes:

``` bash
docker compose down
```

Simulate crash:

``` bash
docker stop node2
docker start node2
```

------------------------------------------------------------------------

## 🚨 Troubleshooting

  -----------------------------------------------------------------------
  Issue                    Cause                        Fix
  ------------------------ ---------------------------- -----------------
  Node unreachable         Docker port not mapped       Check published
                                                        ports

  Election loops           Network delay                Randomize
                                                        election timeout
                                                        (150--300ms)

  Works on Windows but not Localhost misused            Use node
  Docker                                                hostnames (node1,
                                                        node2, node3)
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 📜 License

This project is for educational use under Distributed Systems
coursework.
