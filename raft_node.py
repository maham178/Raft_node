import asyncio
import aiohttp
import random
import time
from state_machine import StateMachine
from rpc_server import RaftRPCServer

class RaftNode:
    def __init__(self, port, peers, host):
        self.port = port
        self.address = f"http://{host}:{port}"
        self.peers = [p for p in peers if p != self.address]

        self.node_id = f"node{port - 8000}"
        self.current_term = 0
        self.voted_for = None
        self.log = []  # Raft log entries [{"term":x, "command":y}, ...]

        self.commit_index = -1
        self.last_applied = -1
        self.role = "follower"
        self.leader_addr = None

        self.state_machine = StateMachine()
        self.rpc = RaftRPCServer(self)

        self.heartbeat_interval = 0.5
        self.last_heartbeat = time.time()
        self.election_timeout = self.random_timeout()
        self.election_reset_event = asyncio.Event()
        self._stop = False

    def random_timeout(self):
        return random.uniform(5.0, 10.0)

    def _peer_name(self, addr):
        try:
            port = int(addr.split(":")[-1])
            return f"node{port - 8000}"
        except:
            return addr

    # ------------------- RPC Handlers -------------------
    async def handle_request_vote(self, term, candidate_id, last_log_index, last_log_term):
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = "follower"

        if term < self.current_term:
            return {"term": self.current_term, "voteGranted": False}

        my_last_index = len(self.log) - 1
        my_last_term = self.log[my_last_index]["term"] if my_last_index >= 0 else 0
        up_to_date = (last_log_term > my_last_term) or \
                     (last_log_term == my_last_term and last_log_index >= my_last_index)

        if (self.voted_for is None or self.voted_for == candidate_id) and up_to_date:
            self.voted_for = candidate_id
            self.last_heartbeat = time.monotonic()
            self.election_reset_event.set()
            print(f"[VOTE] {self.node_id} voted for {self._peer_name(candidate_id)} (term {term})")
            return {"term": self.current_term, "voteGranted": True}

        return {"term": self.current_term, "voteGranted": False}

    async def handle_append_entries(self, term, leader_id, prev_log_index, prev_log_term, entries, leader_commit):
        if term < self.current_term:
            return {"term": self.current_term, "success": False}

        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = "follower"

        self.leader_addr = leader_id
        self.last_heartbeat = time.monotonic()
        self.election_reset_event.set()

        # Handle first log entry case
        if prev_log_index == -1:
            prev_log_term = 0

        # Log consistency check
        if prev_log_index >= 0:
            if prev_log_index >= len(self.log) or self.log[prev_log_index]["term"] != prev_log_term:
                self.log = self.log[:prev_log_index]  # truncate conflicting entry
                return {"term": self.current_term, "success": False}

        # Append new entries
        for i, entry in enumerate(entries):
            idx = prev_log_index + 1 + i
            if idx < len(self.log):
                if self.log[idx]["term"] != entry["term"]:
                    self.log[idx:] = entries[i:]  # overwrite conflict
                    break
            else:
                self.log.append(entry)

        if entries:
            print(f"[REPL] {self.node_id} appended {len(entries)} entries from leader {self._peer_name(leader_id)}")

        # Update commit index and apply entries
        if leader_commit is not None and leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log) - 1)
            await self.apply_committed_entries()

        return {"term": self.current_term, "success": True}

    # ------------------- Leader replication -------------------
    async def replicate_log_entry(self, entry):
        self.log.append(entry)
        successes = 1  # Leader counts itself
        total_nodes = len(self.peers) + 1
        majority = (total_nodes // 2) + 1

        async with aiohttp.ClientSession() as session:
            tasks = [self._send_append_entries(session, peer, [entry]) for peer in self.peers]
            results = await asyncio.gather(*tasks, return_exceptions=True)

        for i, r in enumerate(results):
            peer_name = self._peer_name(self.peers[i])
            if isinstance(r, bool) and r:
                successes += 1
            else:
                print(f"[WARN] {self.node_id} failed to replicate to {peer_name}")

        committed = successes >= majority
        if committed:
            self.commit_index = len(self.log) - 1
            await self.apply_committed_entries()

        print(f"[REPL] {self.node_id} replicated entry to {successes}/{total_nodes} nodes "
              f"{'(committed)' if committed else '(not committed)'}")
        return committed

    async def _send_append_entries(self, session, peer, entries):
        prev_log_index = len(self.log) - 1 - len(entries)
        prev_log_term = self.log[prev_log_index]["term"] if prev_log_index >= 0 else 0
        payload = {
            "term": self.current_term,
            "leader_id": self.address,
            "prev_log_index": prev_log_index,
            "prev_log_term": prev_log_term,
            "entries": entries,
            "leader_commit": self.commit_index,
        }
        try:
            async with session.post(f"{peer}/append_entries", json=payload, timeout=5) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get("success", False)
        except Exception as e:
            print(f"[WARN] {self.node_id} append_entries to {self._peer_name(peer)} failed: {e}")
        return False

    # ------------------- Apply entries -------------------
    async def apply_committed_entries(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            await self.state_machine.apply(entry["command"])
            print(f"[STATE] {entry['command']}")
            print(f"[COMMIT] {self.node_id} committed entry: {entry}")
        # Print full log
        print(f"[FULL LOG] {self.node_id} log: {self.log}")

    # ------------------- Election -------------------
    async def start_election(self):
        self.role = "candidate"
        self.current_term += 1
        self.voted_for = self.address
        votes = 1
        self.last_heartbeat = time.time()
        self.election_timeout = self.random_timeout()
        self.election_reset_event.clear()

        print(f"[ELECTION] {self.node_id} started election (term {self.current_term})")

        last_log_index = len(self.log) - 1
        last_log_term = self.log[last_log_index]["term"] if last_log_index >= 0 else 0

        async with aiohttp.ClientSession() as session:
            tasks = []
            for peer in self.peers:
                payload = {
                    "term": self.current_term,
                    "candidate_id": self.address,
                    "last_log_index": last_log_index,
                    "last_log_term": last_log_term
                }
                tasks.append(asyncio.create_task(self._request_vote(session, peer, payload)))
            results = await asyncio.gather(*tasks, return_exceptions=True)

        for r in results:
            if r is True:
                votes += 1

        total_nodes = len(self.peers) + 1
        majority = (total_nodes // 2) + 1

        if votes >= majority:
            print(f"[ELECTION] {self.node_id} won election with {votes}/{total_nodes} votes")
            await self.become_leader()
        else:
            print(f"[ELECTION] {self.node_id} failed election (votes={votes}/{total_nodes})")
            self.role = "follower"
            self.voted_for = None
            self.election_timeout = self.random_timeout()

    async def _request_vote(self, session, peer, payload):
        try:
            async with session.post(f"{peer}/request_vote", json=payload, timeout=3) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    term = data.get("term", 0)
                    if term > self.current_term:
                        self.current_term = term
                        self.role = "follower"
                        self.voted_for = None
                        return False
                    return data.get("voteGranted", False)
        except Exception:
            return False
        return False

    # ------------------- Heartbeats -------------------
    async def heartbeat_loop(self):
        while self.role == "leader" and not self._stop:
            async with aiohttp.ClientSession() as session:
                tasks = []
                for peer in self.peers:
                    payload = {
                        "term": self.current_term,
                        "leader_id": self.address,
                        "prev_log_index": len(self.log) - 1,
                        "prev_log_term": self.log[-1]["term"] if self.log else 0,
                        "entries": [],
                        "leader_commit": self.commit_index,
                    }
                    tasks.append(asyncio.create_task(session.post(f"{peer}/append_entries", json=payload)))
                await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(self.heartbeat_interval)

    async def become_leader(self):
        self.role = "leader"
        self.leader_addr = self.address
        print(f"[LEADER] {self.node_id} became leader (term {self.current_term})")
        asyncio.create_task(self.heartbeat_loop())

    async def election_timer_loop(self):
        while not self._stop:
            try:
                await asyncio.wait_for(self.election_reset_event.wait(), timeout=self.election_timeout)
                self.election_reset_event.clear()
            except asyncio.TimeoutError:
                if self.role != "leader":
                    await self.start_election()

    # ------------------- Run Node -------------------
    async def run(self):
        print(f"[RPC] {self.node_id} listening on port {self.port}")
        await self.rpc.start_server()
        await self.election_timer_loop()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", required=True)
    parser.add_argument("--hostName", required=True)
    args = parser.parse_args()

    peers = [p.strip() for p in args.peers.split(",") if p.strip()]
    node = RaftNode(args.port, peers, host=args.hostName)

    try:
        asyncio.run(node.run())
    except KeyboardInterrupt:
        print("shutting down")
