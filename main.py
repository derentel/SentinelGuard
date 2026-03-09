import asyncio
import time
from typing import Dict, List, Optional
from dataclasses import dataclass
from collections import deque

@dataclass
class BackendNode:
    url: str
    weight: int = 1
    active: bool = True
    current_connections: int = 0

class RateLimiter:
    def __init__(self, requests_limit: int, window: int):
        self.limit = requests_limit
        self.window = window
        self.requests = deque()

    def allow(self) -> bool:
        now = time.time()
        while self.requests and self.requests[0] < now - self.window:
            self.requests.popleft()
        
        if len(self.requests) < self.limit:
            self.requests.append(now)
            return True
        return False

class SentinelProxy:
    def __init__(self, listen_host: str, listen_port: int):
        self.host = listen_host
        self.port = listen_port
        self.backends: List[BackendNode] = []
        self.rate_limiters: Dict[str, RateLimiter] = {}
        self._loop = asyncio.get_event_loop()

    def add_backend(self, url: str, weight: int = 1):
        self.backends.append(BackendNode(url, weight))

    def _get_next_backend(self) -> BackendNode:
        return min([b for b in self.backends if b.active], key=lambda x: x.current_connections)

    async def _stream_data(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while not reader.at_eof():
                data = await reader.read(8192)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()

    async def handle_request(self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter):
        client_addr = client_writer.get_extra_info('peername')[0]
        
        if client_addr not in self.rate_limiters:
            self.rate_limiters[client_addr] = RateLimiter(100, 60)
        
        if not self.rate_limiters[client_addr].allow():
            client_writer.write(b"HTTP/1.1 429 Too Many Requests\r\n\r\n")
            await client_writer.drain()
            client_writer.close()
            return

        target = self._get_next_backend()
        target.current_connections += 1
        
        try:
            target_host, target_port = target.url.split(':')
            remote_reader, remote_writer = await asyncio.open_connection(target_host, int(target_port))

            await asyncio.gather(
                self._stream_data(client_reader, remote_writer),
                self._stream_data(remote_reader, client_writer)
            )
        except Exception:
            pass
        finally:
            target.current_connections -= 1
            if not client_writer.is_closing():
                client_writer.close()

    async def run(self):
        server = await asyncio.start_server(self.handle_request, self.host, self.port)
        async with server:
            await server.serve_forever()

if __name__ == "__main__":
    proxy = SentinelProxy("0.0.0.0", 8080)
    proxy.add_backend("127.0.0.1:9001")
    proxy.add_backend("127.0.0.1:9002")
    asyncio.run(proxy.run())
