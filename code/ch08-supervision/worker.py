"""A Python agent worker behind an Erlang port opened with {packet, 4}."""
import struct
import sys


def read_frame(stream) -> bytes | None:
    header = stream.read(4)
    if len(header) < 4:
        return None  # the port closed, so the worker exits
    (length,) = struct.unpack(">I", header)
    return stream.read(length)


def write_frame(stream, payload: bytes) -> None:
    stream.write(struct.pack(">I", len(payload)) + payload)
    stream.flush()


def main() -> None:
    name = sys.argv[1] if len(sys.argv) > 1 else "worker"
    while (task := read_frame(sys.stdin.buffer)) is not None:
        if task == b"crash":
            sys.exit(3)  # the GenServer receives exit status 3 and stops
        write_frame(sys.stdout.buffer, f"{name} took '{task.decode()}'".encode())


main()
