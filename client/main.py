"""
TermArena — Client Entry Point, CLI Parsing, and Graceful Shutdown.

Team Members:
  - Dusmurodov Odiljon (25013465)
  - <Teammate 2 Name> (<Student ID>)
  - <Teammate 3 Name> (<Student ID>)
"""

from __future__ import annotations

import argparse
import os
import sys

from common.protocol import DEFAULT_TCP_PORT, DEFAULT_UDP_PORT, is_valid_nick
from client.net_client import NetClient
from client.renderer import TermArenaRenderer


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="TermArena Multiplayer Terminal Client")
    parser.add_argument(
        "--host",
        "--server",
        dest="host",
        default="127.0.0.1",
        help="Server IP/hostname (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--tcp-port",
        type=int,
        default=DEFAULT_TCP_PORT,
        help=f"Server TCP lobby port (default: {DEFAULT_TCP_PORT})",
    )
    parser.add_argument(
        "--udp-port",
        type=int,
        default=DEFAULT_UDP_PORT,
        help=f"Server UDP game port (default: {DEFAULT_UDP_PORT})",
    )
    parser.add_argument(
        "--nick",
        default="",
        help="Player nickname (1-16 chars, alphanumeric/_/-). Prompts if omitted.",
    )
    return parser.parse_args()


def resolve_nickname(cli_nick: str) -> str:
    nick = cli_nick.strip()
    if nick and is_valid_nick(nick):
        return nick

    if nick:
        print("Invalid nickname format. Use 1-16 alphanumeric, '_' or '-' characters.")

    default_nick = f"player_{os.getpid() % 1000}"
    try:
        entered = input(f"Enter nickname [{default_nick}]: ").strip()
    except (EOFError, KeyboardInterrupt):
        print()
        sys.exit(0)

    nick = entered or default_nick
    if not is_valid_nick(nick):
        print(f"Using fallback nickname '{default_nick}'.")
        return default_nick
    return nick


def main() -> None:
    args = parse_args()
    nick = resolve_nickname(args.nick)

    net_client = NetClient(
        host=args.host,
        tcp_port=args.tcp_port,
        udp_port=args.udp_port,
        nick=nick,
    )

    try:
        net_client.connect()
    except OSError as exc:
        print(f"[Client] Failed to connect to {args.host}:{args.tcp_port}: {exc}", file=sys.stderr)
        sys.exit(1)

    renderer = TermArenaRenderer(net_client)
    try:
        renderer.run()
    except KeyboardInterrupt:
        pass
    finally:
        net_client.close()


if __name__ == "__main__":
    main()
