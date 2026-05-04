#!/usr/bin/env python3
"""
router.py

A simple RIP/RIPng-inspired distance-vector routing simulator.

This script represents one router per instance. To communicate, routers broadcast JSON distance-vector advertising to their neighbours via localhost UDP connections. The objective is instructive, showing how to build a routing table by exchanging route information, not how a production router forwards IP packets.
"""

from __future__ import annotations

import argparse
import json
import select
import signal
import socket
import sys
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any


INFINITY = 16
BUFFER_SIZE = 65535


@dataclass
class Route:
    destination: str
    metric: int
    next_hop: str
    learned_from: str
    updated_at: float
    direct: bool = False


class DistanceVectorRouter:
    def __init__(
        self,
        router_id: str,
        topology_path: Path,
        update_interval: float,
        duration: float,
        startup_delay: float,
    ) -> None:
        self.router_id = router_id
        self.topology_path = topology_path
        self.update_interval = update_interval
        self.duration = duration
        self.startup_delay = startup_delay
        self.running = True
        self.sequence = 0

        topology = json.loads(topology_path.read_text(encoding="utf-8"))
        routers = topology["routers"]
        if router_id not in routers:
            raise SystemExit(f"Router {router_id!r} was not found in {topology_path}")

        self.config = routers[router_id]
        self.port = int(self.config["port"])
        self.neighbours = self.config.get("neighbours", {})
        self.table: dict[str, Route] = {}

        for network in self.config.get("networks", []):
            self.table[network] = Route(
                destination=network,
                metric=0,
                next_hop="direct",
                learned_from=self.router_id,
                updated_at=time.time(),
                direct=True,
            )

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", self.port))
        self.sock.setblocking(False)

    def log(self, message: str) -> None:
        print(f"[{time.strftime('%H:%M:%S')}] Router {self.router_id}: {message}", flush=True)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def install_signal_handlers(self) -> None:
        def stop(_signum: int, _frame: Any) -> None:
            self.running = False

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)

    def route_entries_for(self, neighbour_id: str) -> list[dict[str, Any]]:
        """
        The simulator used poisoned reverse, advertising neighbor-learned routes with metric 16. This distance-vector loop-reduction method simplifies message inspection during demonstrations.""
        """
        entries: list[dict[str, Any]] = []
        for destination in sorted(self.table):
            route = self.table[destination]
            metric = route.metric
            if route.next_hop == neighbour_id and not route.direct:
                metric = INFINITY
            entries.append({"destination": destination, "metric": min(metric, INFINITY)})
        return entries

    def advertise(self, reason: str) -> None:
        self.sequence += 1
        for neighbour_id, neighbour in sorted(self.neighbours.items()):
            message = {
                "type": "distance_vector_update",
                "sender": self.router_id,
                "sequence": self.sequence,
                "reason": reason,
                "routes": self.route_entries_for(neighbour_id),
            }
            payload = json.dumps(message, sort_keys=True).encode("utf-8")
            address = ("127.0.0.1", int(neighbour["port"]))
            self.sock.sendto(payload, address)
            self.log(
                f"sent {reason} update #{self.sequence} to {neighbour_id} "
                f"on UDP port {neighbour['port']} with {len(message['routes'])} routes"
            )

    def handle_message(self, data: bytes, source: tuple[str, int]) -> None:
        try:
            message = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self.log(f"ignored invalid message from {source}: {exc}")
            return

        if message.get("type") != "distance_vector_update":
            self.log(f"ignored unknown message type from {source}: {message.get('type')}")
            return

        sender = message.get("sender")
        if sender not in self.neighbours:
            self.log(f"ignored update from non-neighbour {sender!r} at {source}")
            return

        link_cost = int(self.neighbours[sender]["cost"])
        routes = message.get("routes", [])
        self.log(
            f"received update #{message.get('sequence')} from {sender} "
            f"containing {len(routes)} route(s)"
        )

        changed = False
        for advertised in routes:
            destination = advertised.get("destination")
            if not isinstance(destination, str):
                continue

            advertised_metric = int(advertised.get("metric", INFINITY))
            candidate_metric = min(INFINITY, advertised_metric + link_cost)

            current = self.table.get(destination)

            if current and current.direct:
                continue

            if current is None and candidate_metric < INFINITY:
                self.table[destination] = Route(
                    destination=destination,
                    metric=candidate_metric,
                    next_hop=sender,
                    learned_from=sender,
                    updated_at=time.time(),
                    direct=False,
                )
                self.log(
                    f"learned {destination} via {sender} "
                    f"(metric {candidate_metric})"
                )
                changed = True
                continue

            if current is None:
                continue

            route_via_same_neighbour = current.next_hop == sender
            better_route = candidate_metric < current.metric

            if better_route or route_via_same_neighbour:
                if current.metric != candidate_metric or current.next_hop != sender:
                    old_metric = current.metric
                    current.metric = candidate_metric
                    current.next_hop = sender
                    current.learned_from = sender
                    current.updated_at = time.time()
                    self.log(
                        f"updated {destination}: metric {old_metric} -> "
                        f"{candidate_metric}, next hop {sender}"
                    )
                    changed = True

        if changed:
            self.print_table(title="Routing table changed")
            self.advertise("triggered")

    def print_table(self, title: str = "Routing table") -> None:
        self.log(title)
        print(
            f"  {'Destination prefix':<26} {'Metric':<6} {'Next hop':<9} {'Source':<8}",
            flush=True,
        )
        print(f"  {'-' * 26} {'-' * 6} {'-' * 9} {'-' * 8}", flush=True)
        for destination in sorted(self.table):
            route = self.table[destination]
            metric = "∞" if route.metric >= INFINITY else str(route.metric)
            source = "direct" if route.direct else "learned"
            print(
                f"  {destination:<26} {metric:<6} {route.next_hop:<9} {source:<8}",
                flush=True,
            )

    def run(self) -> None:
        self.install_signal_handlers()
        self.log(
            f"listening on UDP port {self.port}; neighbours: "
            f"{', '.join(sorted(self.neighbours)) or 'none'}"
        )
        self.print_table("Initial routing table")

        time.sleep(self.startup_delay)
        self.advertise("initial")
        next_periodic_update = time.monotonic() + self.update_interval
        stop_at = time.monotonic() + self.duration

        try:
            while self.running and time.monotonic() < stop_at:
                timeout = max(0.0, min(0.25, next_periodic_update - time.monotonic()))
                readable, _, _ = select.select([self.sock], [], [], timeout)
                for ready_sock in readable:
                    data, source = ready_sock.recvfrom(BUFFER_SIZE)
                    self.handle_message(data, source)

                if time.monotonic() >= next_periodic_update:
                    self.advertise("periodic")
                    next_periodic_update = time.monotonic() + self.update_interval
        finally:
            self.print_table("Final routing table")
            self.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run one simulated distance-vector router.")
    parser.add_argument("--id", required=True, help="Router ID from topology.json, e.g. A")
    parser.add_argument(
        "--topology",
        default=str(Path(__file__).with_name("topology.json")),
        help="Path to topology JSON file",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=2.0,
        help="Seconds between periodic routing advertisements",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=10.0,
        help="Seconds to run before printing the final table and exiting",
    )
    parser.add_argument(
        "--startup-delay",
        type=float,
        default=0.5,
        help="Delay before first advertisement so neighbours can bind sockets",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    router = DistanceVectorRouter(
        router_id=args.id,
        topology_path=Path(args.topology),
        update_interval=args.interval,
        duration=args.duration,
        startup_delay=args.startup_delay,
    )
    router.run()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
