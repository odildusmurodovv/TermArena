"""
TermArena — Dual-Socket Client Networking Layer (TCP Thread + Non-Blocking UDP).

Team Members:
  - Dusmurodov Odiljon (25013465)
  - <Teammate 2 Name> (<Student ID>)
  - <Teammate 3 Name> (<Student ID>)
"""

from __future__ import annotations

import socket
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional

from common.protocol import (
    ARENA_HEIGHT,
    ARENA_WIDTH,
    WorldSnapshot,
    encode_tcp_line,
    extract_tcp_lines,
    pack_client_input,
    parse_tcp_command,
    unpack_world_snapshot,
)


@dataclass
class LobbyPlayer:
    player_id: int
    nick: str
    ready: bool


@dataclass
class NetworkTelemetry:
    packets_sent: int = 0
    packets_recv: int = 0
    packets_dropped_ooo: int = 0
    packets_corrupted: int = 0
    packets_lost: int = 0
    rtt_ms: float = 0.0
    last_snapshot_ts: float = 0.0

    @property
    def loss_percent(self) -> float:
        total = self.packets_recv + self.packets_lost
        if total == 0:
            return 0.0
        return (self.packets_lost / total) * 100.0


@dataclass
class ClientState:
    connected: bool = False
    disconnect_reason: str = ""
    player_id: int = 0
    nick: str = ""
    in_match: bool = False
    countdown: int = 0
    arena_width: int = ARENA_WIDTH
    arena_height: int = ARENA_HEIGHT
    last_winner: str = ""
    status_notice: str = ""
    lobby_players: Dict[int, LobbyPlayer] = field(default_factory=dict)
    chat_log: Deque[str] = field(default_factory=lambda: deque(maxlen=50))
    snapshot: Optional[WorldSnapshot] = None
    telemetry: NetworkTelemetry = field(default_factory=NetworkTelemetry)


class NetClient:
    """
    Manages a blocking TCP socket on a background daemon thread for CRLF lobby/chat
    messages and a non-blocking ephemeral UDP socket for real-time gameplay I/O.
    """

    def __init__(self, host: str, tcp_port: int, udp_port: int, nick: str) -> None:
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.initial_nick = nick

        self.state = ClientState(nick=nick)
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._running = False

        self.tcp_sock: Optional[socket.socket] = None
        self.udp_sock: Optional[socket.socket] = None
        self._tcp_thread: Optional[threading.Thread] = None

        self._udp_send_seq: int = 0
        self._last_server_udp_seq: int = 0
        self._last_ping_sent: float = 0.0

    def connect(self) -> None:
        # 1. Establish TCP Control Channel
        tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        tcp_sock.settimeout(5.0)
        tcp_sock.connect((self.host, self.tcp_port))
        tcp_sock.settimeout(0.5)
        self.tcp_sock = tcp_sock

        # 2. Bind Ephemeral Local UDP Socket in Non-Blocking Mode
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("0.0.0.0", 0))
        udp_sock.setblocking(False)
        self.udp_sock = udp_sock
        local_udp_port = udp_sock.getsockname()[1]

        self._running = True
        with self._lock:
            self.state.connected = True

        self._tcp_thread = threading.Thread(
            target=self._tcp_recv_loop, name="TCPClientReader", daemon=True
        )
        self._tcp_thread.start()

        # 3. Perform Initial Handshake (NICK + UDP_PORT)
        self.send_tcp(f"NICK {self.initial_nick}")
        self.send_tcp(f"UDP_PORT {local_udp_port}")

    def close(self) -> None:
        if self._running:
            try:
                self.send_tcp("QUIT")
            except OSError:
                pass
        self._running = False

        if self.tcp_sock is not None:
            try:
                self.tcp_sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.tcp_sock.close()
            except OSError:
                pass
            self.tcp_sock = None

        if self.udp_sock is not None:
            try:
                self.udp_sock.close()
            except OSError:
                pass
            self.udp_sock = None

        if self._tcp_thread is not None and self._tcp_thread.is_alive():
            self._tcp_thread.join(timeout=1.0)

    # ------------------------------------------------------------------
    # Outgoing TCP Control Commands
    # ------------------------------------------------------------------
    def send_tcp(self, line: str) -> None:
        if self.tcp_sock is None:
            return
        data = encode_tcp_line(line)
        with self._send_lock:
            try:
                self.tcp_sock.sendall(data)
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                self._mark_disconnected(f"Connection lost: {exc}")

    def toggle_ready(self) -> None:
        self.send_tcp("READY")

    def send_chat(self, message: str) -> None:
        cleaned = message.strip()
        if cleaned:
            self.send_tcp(f"CHAT {cleaned}")

    def maybe_send_ping(self) -> None:
        now = time.monotonic()
        if now - self._last_ping_sent >= 2.0 and self.state.connected:
            self._last_ping_sent = now
            ts_ms = int(now * 1000)
            self.send_tcp(f"PING {ts_ms}")

    # ------------------------------------------------------------------
    # UDP Real-Time Gameplay I/O (Called from Main UI Loop)
    # ------------------------------------------------------------------
    def send_input(self, keys_mask: int) -> None:
        if self.udp_sock is None or keys_mask == 0:
            return
        with self._lock:
            pid = self.state.player_id
            in_match = self.state.in_match
        if not in_match or pid == 0:
            return

        self._udp_send_seq += 1
        packet = pack_client_input(pid, self._udp_send_seq, keys_mask)
        try:
            self.udp_sock.sendto(packet, (self.host, self.udp_port))
            with self._lock:
                self.state.telemetry.packets_sent += 1
        except OSError:
            pass

    def poll_udp(self) -> None:
        """Drain all queued UDP world snapshots without blocking the UI thread."""
        if self.udp_sock is None:
            return

        latest_snap: Optional[WorldSnapshot] = None
        recv_count = 0
        ooo_count = 0
        corrupt_count = 0
        lost_count = 0

        while True:
            try:
                data, _addr = self.udp_sock.recvfrom(4096)
            except BlockingIOError:
                break
            except OSError:
                break

            snap = unpack_world_snapshot(data)
            if snap is None:
                corrupt_count += 1
                continue

            if snap.seq <= self._last_server_udp_seq:
                ooo_count += 1
                continue

            if self._last_server_udp_seq > 0 and snap.seq > self._last_server_udp_seq + 1:
                lost_count += snap.seq - self._last_server_udp_seq - 1

            self._last_server_udp_seq = snap.seq
            latest_snap = snap
            recv_count += 1

        if recv_count or ooo_count or corrupt_count or lost_count:
            with self._lock:
                t = self.state.telemetry
                t.packets_recv += recv_count
                t.packets_dropped_ooo += ooo_count
                t.packets_corrupted += corrupt_count
                t.packets_lost += lost_count
                if latest_snap is not None:
                    self.state.snapshot = latest_snap
                    t.last_snapshot_ts = time.monotonic()

    # ------------------------------------------------------------------
    # Background TCP Listener Thread
    # ------------------------------------------------------------------
    def _tcp_recv_loop(self) -> None:
        recv_buf = bytearray()
        while self._running and self.tcp_sock is not None:
            try:
                chunk = self.tcp_sock.recv(4096)
            except socket.timeout:
                continue
            except (ConnectionResetError, OSError) as exc:
                self._mark_disconnected(f"Disconnected from server: {exc}")
                return

            if not chunk:
                self._mark_disconnected("Server closed the connection.")
                return

            recv_buf.extend(chunk)
            for line in extract_tcp_lines(recv_buf):
                if line:
                    self._handle_tcp_message(line)

    def _handle_tcp_message(self, line: str) -> None:
        cmd, arg = parse_tcp_command(line)

        with self._lock:
            if cmd == "200":
                parts = arg.split()
                if len(parts) >= 3 and parts[0] == "OK" and parts[1] == "WELCOME":
                    self.state.player_id = int(parts[2])
                elif len(parts) >= 4 and parts[0] == "OK" and parts[1] == "NICK":
                    self.state.player_id = int(parts[2])
                    self.state.nick = parts[3]
                    self.state.status_notice = f"Connected as {self.state.nick} (P{self.state.player_id})"
            elif cmd == "400":
                err_msg = arg[4:] if arg.startswith("ERR ") else arg
                self.state.status_notice = f"Error: {err_msg}"
                self.state.chat_log.append(f"[ERR] {err_msg}")
            elif cmd == "LOBBY":
                updated: Dict[int, LobbyPlayer] = {}
                if arg:
                    for item in arg.split(","):
                        bits = item.split(":")
                        if len(bits) == 3:
                            pid = int(bits[0])
                            updated[pid] = LobbyPlayer(
                                player_id=pid,
                                nick=bits[1],
                                ready=(bits[2] == "1"),
                            )
                self.state.lobby_players = updated
            elif cmd == "COUNTDOWN":
                try:
                    self.state.countdown = int(arg)
                except ValueError:
                    self.state.countdown = 0
            elif cmd == "START":
                dims = arg.split()
                if len(dims) == 2:
                    self.state.arena_width = int(dims[0])
                    self.state.arena_height = int(dims[1])
                self.state.in_match = True
                self.state.countdown = 0
                self.state.last_winner = ""
                self.state.status_notice = "FIGHT!"
            elif cmd == "CHAT":
                self.state.chat_log.append(arg)
            elif cmd == "GAMEOVER":
                parts = arg.split(" ", 1)
                winner_nick = parts[1] if len(parts) == 2 else arg
                self.state.in_match = False
                self.state.countdown = 0
                self.state.last_winner = winner_nick
                self.state.status_notice = f"Winner: {winner_nick}"
            elif cmd == "PONG":
                try:
                    sent_ms = int(arg)
                    now_ms = int(time.monotonic() * 1000)
                    self.state.telemetry.rtt_ms = max(0.0, float(now_ms - sent_ms))
                except ValueError:
                    pass

    def _mark_disconnected(self, reason: str) -> None:
        with self._lock:
            self.state.connected = False
            self.state.in_match = False
            if not self.state.disconnect_reason:
                self.state.disconnect_reason = reason

    # ------------------------------------------------------------------
    # Thread-Safe Snapshot Getter for Renderer
    # ------------------------------------------------------------------
    def get_render_state(self) -> tuple:
        with self._lock:
            return (
                self.state.connected,
                self.state.disconnect_reason,
                self.state.player_id,
                self.state.nick,
                self.state.in_match,
                self.state.countdown,
                self.state.last_winner,
                self.state.status_notice,
                list(self.state.lobby_players.values()),
                list(self.state.chat_log),
                self.state.snapshot,
                NetworkTelemetry(
                    packets_sent=self.state.telemetry.packets_sent,
                    packets_recv=self.state.telemetry.packets_recv,
                    packets_dropped_ooo=self.state.telemetry.packets_dropped_ooo,
                    packets_corrupted=self.state.telemetry.packets_corrupted,
                    packets_lost=self.state.telemetry.packets_lost,
                    rtt_ms=self.state.telemetry.rtt_ms,
                    last_snapshot_ts=self.state.telemetry.last_snapshot_ts,
                ),
            )
