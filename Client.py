import asyncio
import aiohttp

DEFAULT_PORTS = [8001, 8002, 8003]
BASE_URL = "http://localhost:{}"

class RaftClient:
    def __init__(self):
        self.known_nodes = [BASE_URL.format(p) for p in DEFAULT_PORTS]
        self.leader = None

    async def send_command(self, command):
        nodes_to_try = [self.leader] + [n for n in self.known_nodes if n != self.leader] if self.leader else self.known_nodes

        for node in nodes_to_try:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.post(f"{node}/client_request", json={"command": command}, timeout=5) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            if "redirect" in data:
                                self.leader = data["redirect"]
                                continue
                            elif data.get("success", False):
                                print(f"[OK] Command applied via {node}")
                                return True
                            else:
                                print(f"[WARN] {node} failed: {data}")
            except Exception as e:
                print(f"[WARN] {node} unreachable: {e}")
        print("[ERROR] Command could not be applied, no majority available")
        return False

async def main():
    client = RaftClient()
    print("Connected to RAFT cluster. Commands: set key value | get key | exit")
    while True:
        cmd = input("> ").strip()
        if cmd == "exit":
            break
        await client.send_command(cmd)

if __name__ == "__main__":
    asyncio.run(main())
