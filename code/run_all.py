"""Runs the programs of the chapter folders and reports which of them fail.

A file counts as a program when it has a main guard or runs code at the top level, such as asyncio.run(main()), and
the tests in files named test_*.py run as programs too. The runtime programs find the runtime in runtime/src of the
repository.

    python code/run_all.py                 all chapters
    python code/run_all.py 05 11           Chapters 5 and 11
    python code/run_all.py --jobs 4        four programs at a time
    python code/run_all.py --exclude 06    all chapters but Chapter 6
"""
from __future__ import annotations

import argparse
import ast
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

CODE = Path(__file__).resolve().parent
RUNTIME_SRC = CODE.parent / "runtime" / "src"

# Programs that do not end by design, or that the exercises break on purpose.
SKIP = {
    "ch02-actor-model/broken": "the kernel the exercise breaks on purpose",
    "ch02-actor-model/cycle": "the cycle of asks the exercise sets up, which waits until the deadline",
    "ch06-tool-actors/conventions_server.py": "an MCP server that waits on standard input, started by run_mcp.py",
    "ch08-supervision/worker.py": "the worker that port_driver.py starts and talks to over a pipe",
}


def is_program(path: Path) -> bool:
    tree = ast.parse(path.read_text(), filename=str(path))
    for node in tree.body:
        if isinstance(node, ast.If) and "__main__" in ast.unparse(node.test):
            return True
        if isinstance(node, ast.Expr) and isinstance(node.value, (ast.Call, ast.Await)):
            return True
        if isinstance(node, (ast.For, ast.While, ast.With, ast.AsyncWith)):
            return True
    return False


def skipped(path: Path) -> str | None:
    relative = path.relative_to(CODE).as_posix()
    for prefix, reason in SKIP.items():
        if relative == prefix or relative.startswith(prefix + "/"):
            return reason
    return None


def programs(chapters: list[str], excluded: list[str]) -> list[Path]:
    found = []
    for folder in sorted(p for p in CODE.iterdir() if p.is_dir() and p.name.startswith("ch")):
        if chapters and not any(folder.name.startswith(f"ch{c.zfill(2)}-") for c in chapters):
            continue
        if any(folder.name.startswith(f"ch{c.zfill(2)}-") for c in excluded):
            continue
        for path in sorted(folder.rglob("*.py")):
            if "__pycache__" not in path.parts and is_program(path):
                found.append(path)
    return found


def run(path: Path, timeout: float) -> tuple[Path, str, float, str]:
    reason = skipped(path)
    if reason:
        return path, "skip", 0.0, reason
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(filter(None, [str(RUNTIME_SRC), os.environ.get("PYTHONPATH")])))
    command = [sys.executable, path.name]
    start = time.monotonic()
    try:
        done = subprocess.run(command, cwd=path.parent, env=env, capture_output=True, text=True, timeout=timeout,
                              stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        return path, "fail", time.monotonic() - start, f"did not finish within {timeout:.0f} s"
    seconds = time.monotonic() - start
    if done.returncode != 0:
        tail = (done.stderr or done.stdout).strip().splitlines()[-12:]
        return path, "fail", seconds, "\n".join(tail)
    return path, "ok", seconds, ""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("chapters", nargs="*", help="chapter numbers, such as 5 or 05; all chapters when left out")
    parser.add_argument("--jobs", type=int, default=1, help="programs to run at a time")
    parser.add_argument("--timeout", type=float, default=900.0, help="seconds a program may take")
    parser.add_argument("--exclude", nargs="*", default=[], help="chapter numbers to leave out")
    args = parser.parse_args()
    if sys.version_info < (3, 11):
        print("The programs need Python 3.11 or later.", file=sys.stderr)
        return 2
    failed = 0
    with ThreadPoolExecutor(max_workers=max(1, args.jobs)) as pool:
        for path, status, seconds, detail in pool.map(lambda p: run(p, args.timeout), programs(args.chapters, args.exclude)):
            print(f"{status:4}  {seconds:6.1f} s  {path.relative_to(CODE).as_posix()}", flush=True)
            if status == "skip":
                print(f"      skipped, {detail}")
            elif status == "fail":
                failed += 1
                print("      " + detail.replace("\n", "\n      "))
    print(f"{failed} failed" if failed else "all programs finished without errors")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
