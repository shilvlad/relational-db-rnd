#!/usr/bin/env python3
"""Prove no new snapshot sees a partly installed durable transaction."""
import os
import pathlib
import select
import subprocess
import sys
import tempfile
import time

def require(ok, message):
    if not ok:
        raise RuntimeError(message)

def line_with_deadline(stream, seconds=15):
    deadline = time.monotonic() + seconds
    result = bytearray()
    while len(result) < 4096:
        remaining = deadline - time.monotonic()
        require(remaining > 0 and select.select([stream], [], [], remaining)[0],
                "timed out waiting for publication probe")
        byte = os.read(stream.fileno(), 1)
        require(byte, "unexpected EOF")
        if byte == b"\n":
            return result.decode()
        result.extend(byte)
    raise RuntimeError("oversized probe response")

def trial(binary, root, merge, scenario):
    env = os.environ.copy()
    env.pop("RDB_FAULT", None)
    root.mkdir()
    def run(action):
        subprocess.run([binary, str(root), action, merge, scenario], env=env,
                       check=True, timeout=30)
    run("seed")
    fault_env = env | {"RDB_FAULT": "install-partial"}
    # Unbuffered pipes: select/read must not compete with buffered readline.
    with tempfile.TemporaryFile() as err:
        proc = subprocess.Popen([binary, str(root), "probe", merge, scenario],
                                env=fault_env, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=err, bufsize=0)
        try:
            require(line_with_deadline(proc.stdout) == "FAULT install-partial",
                    "wrong fault boundary")
            proc.stdin.write(b"probe\n")
            proc.stdin.flush()
            require(line_with_deadline(proc.stdout) ==
                    "PASS old and fresh snapshots before publication",
                    "snapshot visibility oracle failed")
            require(proc.poll() is None, "probe exited prematurely")
        except Exception:
            err.seek(0)
            print(err.read().decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)
            proc.stdin.close()
            proc.stdout.close()
        require(proc.returncode == -9, "probe was not killed by SIGKILL")
    run("recover")
    print(f"PASS {merge}/{scenario}: old/new snapshots, partial-install SIGKILL, recovery and append",
          flush=True)

if __name__ == "__main__":
    require(len(sys.argv) == 2, "usage: publication_test.py PROBE_BINARY")
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="rdb-publish-") as directory:
        for mode in ("bounded", "heap", "paged"):
            for scenario in ("update", "insert", "delete"):
                trial(binary, pathlib.Path(directory) / (mode + "-" + scenario), mode, scenario)
    print("PASS 9 deterministic live publication/recovery cases", flush=True)
