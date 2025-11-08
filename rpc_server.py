from aiohttp import web
import asyncio

class RaftRPCServer:
    def __init__(self, node):
        self.node = node
        self.app = web.Application()
        self.app.add_routes([
            web.post('/request_vote', self.request_vote),
            web.post('/append_entries', self.append_entries),
            web.post('/client_request', self.client_request),
        ])

    async def start_server(self):
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', self.node.port)
        await site.start()

    # ---------------- Handlers ----------------
    async def request_vote(self, request):
        data = await request.json()
        response = await self.node.handle_request_vote(
            term=data.get("term"),
            candidate_id=data.get("candidate_id"),
            last_log_index=data.get("last_log_index"),
            last_log_term=data.get("last_log_term")
        )
        return web.json_response(response)

    async def append_entries(self, request):
        data = await request.json()
        response = await self.node.handle_append_entries(
            term=data.get("term"),
            leader_id=data.get("leader_id"),
            prev_log_index=data.get("prev_log_index"),
            prev_log_term=data.get("prev_log_term"),
            entries=data.get("entries", []),
            leader_commit=data.get("leader_commit", None)
        )
        return web.json_response(response)

    async def client_request(self, request):
        data = await request.json()
        command = data.get("command", "")
        if self.node.role != "leader":
            return web.json_response({
                "success": False,
                "error": "Not leader",
                "redirect": self.node.leader_addr,
                "peers": list(self.node.peers)
            })

        entry = {"term": self.node.current_term, "command": command}
        committed = await self.node.replicate_log_entry(entry)
        if committed:
            return web.json_response({"success": True})
        else:
            return web.json_response({
                "success": False,
                "error": "Replication failed",
                "leader": self.node.leader_addr,
                "peers": list(self.node.peers)
            })
