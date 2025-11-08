import asyncio

class StateMachine:
    def __init__(self):
        self.store = {}

    async def apply(self, command: str):
        """
        Very simple parser: only supports `set key value` and `get key`
        """
        parts = command.strip().split()
        if not parts:
            return None

        cmd = parts[0].lower()
        if cmd == "set" and len(parts) == 3:
            key, value = parts[1], parts[2]
            self.store[key] = value
            print(f"[STATE MACHINE] set {key} = {value}")
            return True
        elif cmd == "get" and len(parts) == 2:
            key = parts[1]
            value = self.store.get(key, None)
            print(f"[STATE MACHINE] get {key} = {value}")
            return value
        else:
            print(f"[STATE MACHINE] unknown command: {command}")
            return None
