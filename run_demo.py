#!/usr/bin/env python3
"""
run_demo.py

Runs all topology.json routers as subprocesses and streams their output with labels. This structure shows how many network components exchange routing messages over sockets.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parent


def stream_output(router_id: str, process: subprocess.Popen[str]) -> None:
    assert process.stdout is not None
    for line in process.stdout:
        print(f"{router_id}> {line}", end="", flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the four-router distance-vector demo.")
    parser.add_argument(
        "--topology",
        default=str(PROJECT_DIR / "topology.json"),
        help="Path to topology JSON file",
    )
    parser.add_argument("--duration", type=float, default=10.0, help="Router runtime in seconds")
    parser.add_argument(
        "--interval",
        type=float,
        default=2.0,
        help="Seconds between periodic routing advertisements",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    topology_path = Path(args.topology)
    topology = json.loads(topology_path.read_text(encoding="utf-8"))
    router_ids = sorted(topology["routers"])

    print("Starting distance-vector routing demo")
    print(f"Topology: {topology_path}")
    print(f"Routers: {', '.join(router_ids)}")
    print("Each router is a separate process with its own UDP socket on localhost.")
    print()

    processes: dict[str, subprocess.Popen[str]] = {}
    threads: list[threading.Thread] = []

    for router_id in router_ids:
        cmd = [
            sys.executable,
            str(PROJECT_DIR / "router.py"),
            "--id",
            router_id,
            "--topology",
            str(topology_path),
            "--duration",
            str(args.duration),
            "--interval",
            str(args.interval),
        ]
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        processes[router_id] = process
        thread = threading.Thread(target=stream_output, args=(router_id, process), daemon=True)
        thread.start()
        threads.append(thread)
        time.sleep(0.1)

    exit_code = 0
    try:
        for router_id, process in processes.items():
            result = process.wait(timeout=args.duration + 5)
            if result != 0:
                exit_code = result
                print(f"Router {router_id} exited with status {result}", file=sys.stderr)
    except KeyboardInterrupt:
        print("\nStopping routers...")
        for process in processes.values():
            process.terminate()
        exit_code = 130
    except subprocess.TimeoutExpired:
        print("A router did not exit on time; terminating remaining processes.", file=sys.stderr)
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        exit_code = 1
    finally:
        for thread in threads:
            thread.join(timeout=1)

    print("\nDemo complete.")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
