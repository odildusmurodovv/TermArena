"""
TermArena — Server Entry Point Coordinating TCP Lobby and 30 Hz UDP Engine.

Team Members:
  - Dusmurodov Odiljon (25013465)
  - <Teammate 2 Name> (<Student ID>)
  - <Teammate 3 Name> (<Student ID>)
"""

from __future__ import annotations

import argparse
import threading

from common.protocol import DEFAULT_TCP_PORT, DEFAULT_UDP_PORT
from server.tcp_lobby import TCPLobbyServer
from server.udp_engine import UDPEngine


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="TermArena Multiplayer Battle Arena Server")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument(
        "--tcp-port", type=int, default=DEFAULT_TCP_PORT, help=f"TCP lobby port (default: {DEFAULT_TCP_PORT})"
    )
    parser.add_argument(
        "--udp-port", type=int, default=DEFAULT_UDP_PORT, help=f"UDP game port (default: {DEFAULT_UDP_PORT})"
    )
    parser.add_argument("--debug", action="store_true", help="Enable verbose TCP/UDP protocol logs")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    # Wire circular callbacks cleanly between TCP lobby and UDP simulation engine
    lobby_ref: list[TCPLobbyServer] = []

    def handle_match_over(winner_id: int, winner_nick: str) -> None:
        if lobby_ref:
            lobby_ref[0].notify_match_over(winner_id, winner_nick)

    udp_engine = UDPEngine(
        host=args.host,
        port=args.udp_port,
        on_match_over=handle_match_over,
        debug=args.debug,
    )

    tcp_lobby = TCPLobbyServer(
        host=args.host,
        port=args.tcp_port,
        on_match_start=udp_engine.start_match,
        on_player_disconnect=udp_engine.remove_player,
        on_udp_endpoint=udp_engine.update_player_endpoint,
        debug=args.debug,
    )
    lobby_ref.append(tcp_lobby)

    udp_thread = threading.Thread(target=udp_engine.run, name="UDPEngine", daemon=True)
    udp_thread.start()

    try:
        tcp_lobby.serve_forever()
    except KeyboardInterrupt:
        print("\n[Server] Shutting down gracefully...", flush=True)
    finally:
        udp_engine.stop()
        tcp_lobby.stop()
        udp_thread.join(timeout=1.0)


if __name__ == "__main__":
    main()
