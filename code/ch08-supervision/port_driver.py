"""Speaks the {packet, 4} framing to worker.py, as the Elixir port would, to test the Python half."""
import struct
import subprocess
import sys


def frame(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def run(tasks: list[bytes]) -> None:
    worker = subprocess.Popen([sys.executable, "worker.py", "coder"],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    out, _ = worker.communicate(b"".join(frame(t) for t in tasks))
    replies = []
    while out:
        (length,) = struct.unpack(">I", out[:4])
        replies.append(out[4:4 + length].decode())
        out = out[4 + length:]
    print(replies, "exit status", worker.returncode)


run([b"fix the missing null check in auth.py"])
run([b"run the tests", b"crash", b"left unread"])
