"""Shared framing only. No imports from the candidate or the grader."""
import json
import socket
import struct
from threading import Lock

HEADER = struct.Struct("!I")
MAX_FRAME = 16 << 20
IDS = ("scenario_id", "request_id", "actor_id")


def reply(request, kind, **fields):
    return {"type": kind, **{key: request[key] for key in IDS}, **fields}


class Channel:
    def __init__(self, sock):
        self.sock = sock
        if sock.family == socket.AF_INET:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = sock.makefile("rb")
        self.lock = Lock()

    def send(self, frame):
        data = json.dumps(frame, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
        if not 0 < len(data) <= MAX_FRAME:
            raise ValueError("invalid frame size")
        with self.lock:
            self.sock.sendall(HEADER.pack(len(data)) + data)

    def receive(self):
        header = self.reader.read(HEADER.size)
        if len(header) != HEADER.size:
            raise EOFError("resident disconnected")
        size, = HEADER.unpack(header)
        if not 0 < size <= MAX_FRAME:
            raise ValueError("invalid frame size")
        data = self.reader.read(size)
        if len(data) != size:
            raise EOFError("incomplete frame")
        frame = json.loads(data.decode("utf-8"))
        if not isinstance(frame, dict) or not all(key in frame for key in (*IDS, "type")):
            raise ValueError("invalid envelope")
        return frame

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()
        self.reader.close()
