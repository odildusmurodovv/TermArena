"""
TermArena — Non-Blocking Multi-Client TCP Lobby & Control Server (selectors).

Team Members:
  - Dusmurodov Odiljon (25013465)
  - <Teammate 2 Name> (<Student ID>)
  - <Teammate 3 Name> (<Student ID>)
"""

from __future__ import annotations

import queue
import selectors
import socket
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional, Tuple

from common.protocol import (
    ARENA_HEIGHT,
    ARENA_WIDTH,
    MATCH_COUNTDOWN_SECS,
    MAX_PLAYERS,
    MAX_TCP_LINE_BYTES,
    MIN_PLAYERS,
    encode_tcp_line,
    extract_tcp_lines,
    is_valid_nick,
    parse_tcp_command,
)


@dataclass
class ClientSession:
    sock: socket.socket
    addr: Tuple[str, int]
    player_id: int
    nick: Optional[str] = None
    udp_port: Optional[int] = None
    ready: bool = False
    recv_buf: bytearray = field(default_factory=bytearray)
    send_buf: bytearray = field(default_factory=bytearray)


class TCPLobbyServer:
    """
    Single-threaded non-blocking TCP lobby server powered by `selectors`.
    Handles CRLF framing, RFC 2812-style commands, lobby roster broadcasts,
    match countdown synchronization, and match-over resets.
    """

    def __init__(
        self,
        host: str,
        port: int,
        on_match_start: Callable[[Dict[int, Tuple[str, Tuple[str, int]]]], None],
        on_player_disconnect: Callable[[int], None],
        on_udp_endpoint: Callable[[int, Tuple[str, int]], None],
        debug: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.on_match_start = on_match_start
        self.on_player_disconnect = on_player_disconnect
        self.on_udp_endpoint = on_udp_endpoint
        self.debug = debug

        self.selector = selectors.DefaultSelector()
        self.listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listen_sock.bind((self.host, self.port))
        self.listen_sock.listen(8)
        self.listen_sock.setblocking(False)
        self.selector.register(self.listen_sock, selectors.EVENT_READ, data=None)

        self.sessions: Dict[socket.socket, ClientSession] = {}
        self.match_active: bool = False
        self.countdown_deadline: Optional[float] = None
        self.last_countdown_sent: int = 0
        self._internal_events: "queue.Queue[Tuple[str, Tuple]]" = queue.Queue()
        self._running = False

    def log(self, msg: str) -> None:
        if self.debug:
            print(f"[TCP] {msg}", flush=True)

    # ------------------------------------------------------------------
    # Thread-Safe Entry Point Called by UDPEngine When a Match Finishes
    # ------------------------------------------------------------------
    def notify_match_over(self, winner_id: int, winner_nick: str) -> None:
        self._internal_events.put(("GAMEOVER", (winner_id, winner_nick)))

    # ------------------------------------------------------------------
    # Main Selector Event Loop
    # ------------------------------------------------------------------
    def serve_forever(self) -> None:
        self._running = True
        print(f"[Server] TCP lobby listening on {self.host}:{self.port}", flush=True)
        try:
            while self._running:
                self._drain_internal_events()
                self._update_countdown()

                events = self.selector.select(timeout=0.05)
                for key, mask in events:
                    if key.data is None:
                        self._accept_connection(key.fileobj)
                    else:
                        session: ClientSession = key.data
                        if mask & selectors.EVENT_READ:
                            self._handle_read(session)
                        if (mask & selectors.EVENT_WRITE) and session.sock in self.sessions:
                            self._handle_write(session)
        finally:
            self.close()

    def stop(self) -> None:
        self._running = False

    def close(self) -> None:
        for sock in list(self.sessions.keys()):
            self._disconnect_client(sock, notify=False)
        try:
            self.selector.unregister(self.listen_sock)
        except Exception:
            pass
        try:
            self.listen_sock.close()
        except OSError:
            pass
        self.selector.close()

    # ------------------------------------------------------------------
    # Socket I/O Helpers
    # ------------------------------------------------------------------
    def _allocate_player_id(self) -> Optional[int]:
        used = {s.player_id for s in self.sessions.values()}
        for pid in range(1, MAX_PLAYERS + 1):
            if pid not in used:
                return pid
        return None

    def _accept_connection(self, server_sock: socket.socket) -> None:
        try:
            conn, addr = server_sock.accept()
        except BlockingIOError:
            return
        except OSError:
            return

        pid = self._allocate_player_id()
        if pid is None or self.match_active:
            reason = "Match in progress" if self.match_active else "Server full (max 3 players)"
            try:
                conn.sendall(encode_tcp_line(f"400 ERR {reason}"))
            except OSError:
                pass
            conn.close()
            self.log(f"Rejected connection from {addr}: {reason}")
            return

        conn.setblocking(False)
        session = ClientSession(sock=conn, addr=addr, player_id=pid)
        self.sessions[conn] = session
        self.selector.register(conn, selectors.EVENT_READ, data=session)
        self.log(f"Accepted {addr} as P{pid}")

        # Cancel any pending countdown because a new player joined
        self._cancel_countdown()
        self._queue_send(session, f"200 OK WELCOME {pid}")
        self._broadcast_lobby()

    def _queue_send(self, session: ClientSession, line: str) -> None:
        if session.sock not in self.sessions:
            return
        session.send_buf.extend(encode_tcp_line(line))
        try:
            self.selector.modify(
                session.sock,
                selectors.EVENT_READ | selectors.EVENT_WRITE,
                data=session,
            )
        except (KeyError, ValueError, OSError):
            pass

    def _broadcast(self, line: str) -> None:
        for session in list(self.sessions.values()):
            self._queue_send(session, line)

    def _handle_read(self, session: ClientSession) -> None:
        try:
            chunk = session.sock.recv(4096)
        except BlockingIOError:
            return
        except (ConnectionResetError, OSError):
            self._disconnect_client(session.sock)
            return

        if not chunk:
            self._disconnect_client(session.sock)
            return

        session.recv_buf.extend(chunk)
        if len(session.recv_buf) > MAX_TCP_LINE_BYTES * 8:
            self._queue_send(session, "400 ERR Line buffer overflow")
            self._disconnect_client(session.sock)
            return

        for line in extract_tcp_lines(session.recv_buf):
            if line:
                self._process_command(session, line)
                if session.sock not in self.sessions:
                    return

    def _handle_write(self, session: ClientSession) -> None:
        if not session.send_buf:
            try:
                self.selector.modify(session.sock, selectors.EVENT_READ, data=session)
            except (KeyError, ValueError, OSError):
                pass
            return

        try:
            sent = session.sock.send(session.send_buf)
        except BlockingIOError:
            return
        except (BrokenPipeError, ConnectionResetError, OSError):
            self._disconnect_client(session.sock)
            return

        if sent > 0:
            del session.send_buf[:sent]
        if not session.send_buf and session.sock in self.sessions:
            try:
                self.selector.modify(session.sock, selectors.EVENT_READ, data=session)
            except (KeyError, ValueError, OSError):
                pass

    def _disconnect_client(self, sock: socket.socket, notify: bool = True) -> None:
        session = self.sessions.pop(sock, None)
        if session is None:
            return
        try:
            self.selector.unregister(sock)
        except Exception:
            pass
        try:
            sock.close()
        except OSError:
            pass

        self.log(f"Disconnected P{session.player_id} ({session.nick or session.addr})")
        if notify:
            self.on_player_disconnect(session.player_id)
            if session.nick:
                self._broadcast(f"CHAT [SERVER]: {session.nick} left the arena.")
            self._cancel_countdown()
            self._broadcast_lobby()

    # ------------------------------------------------------------------
    # RFC 2812-Inspired Command Processing
    # ------------------------------------------------------------------
    def _process_command(self, session: ClientSession, line: str) -> None:
        cmd, arg = parse_tcp_command(line)
        self.log(f"<- P{session.player_id}: {line}")

        if cmd == "NICK":
            self._cmd_nick(session, arg)
        elif cmd == "UDP_PORT":
            self._cmd_udp_port(session, arg)
        elif cmd == "READY":
            self._cmd_ready(session)
        elif cmd == "CHAT":
            self._cmd_chat(session, arg)
        elif cmd == "PING":
            self._queue_send(session, f"PONG {arg}")
        elif cmd == "QUIT":
            self._queue_send(session, "200 OK BYE")
            self._disconnect_client(session.sock)
        else:
            self._queue_send(session, f"400 ERR Unknown command '{cmd}'")

    def _cmd_nick(self, session: ClientSession, nick: str) -> None:
        if not is_valid_nick(nick):
            self._queue_send(
                session,
                "400 ERR Invalid nickname (use 1-16 alphanumeric, '_' or '-' chars)",
            )
            return

        for other in self.sessions.values():
            if other is not session and other.nick and other.nick.lower() == nick.lower():
                self._queue_send(session, f"400 ERR Nickname '{nick}' is already taken")
                return

        old_nick = session.nick
        session.nick = nick
        self._queue_send(session, f"200 OK NICK {session.player_id} {nick}")
        if old_nick is None:
            self._broadcast(f"CHAT [SERVER]: {nick} joined as P{session.player_id}.")
        elif old_nick != nick:
            self._broadcast(f"CHAT [SERVER]: {old_nick} is now known as {nick}.")
        self._broadcast_lobby()
        self._evaluate_match_readiness()

    def _cmd_udp_port(self, session: ClientSession, arg: str) -> None:
        try:
            udp_port = int(arg)
            if not (1 <= udp_port <= 65535):
                raise ValueError
        except ValueError:
            self._queue_send(session, "400 ERR Invalid UDP port")
            return

        session.udp_port = udp_port
        endpoint = (session.addr[0], udp_port)
        self.on_udp_endpoint(session.player_id, endpoint)
        self._queue_send(session, f"200 OK UDP_PORT {udp_port}")
        self._evaluate_match_readiness()

    def _cmd_ready(self, session: ClientSession) -> None:
        if self.match_active:
            self._queue_send(session, "400 ERR Match already in progress")
            return
        if not session.nick:
            self._queue_send(session, "400 ERR Set NICK before readying up")
            return

        session.ready = not session.ready
        state = "READY" if session.ready else "NOT_READY"
        self._queue_send(session, f"200 OK {state}")
        self._broadcast_lobby()
        self._evaluate_match_readiness()

    def _cmd_chat(self, session: ClientSession, text: str) -> None:
        if not text:
            return
        sender = session.nick or f"P{session.player_id}"
        self._broadcast(f"CHAT {sender}: {text[:200]}")

    # ------------------------------------------------------------------
    # Lobby Roster, Countdown, and Match Transitions
    # ------------------------------------------------------------------
    def _broadcast_lobby(self) -> None:
        entries = []
        for s in sorted(self.sessions.values(), key=lambda x: x.player_id):
            name = s.nick or f"P{s.player_id}"
            ready_flag = "1" if s.ready else "0"
            entries.append(f"{s.player_id}:{name}:{ready_flag}")
        self._broadcast(f"LOBBY {','.join(entries)}")

    def _all_players_ready(self) -> bool:
        if len(self.sessions) < MIN_PLAYERS:
            return False
        return all(
            s.nick is not None and s.udp_port is not None and s.ready
            for s in self.sessions.values()
        )

    def _evaluate_match_readiness(self) -> None:
        if self.match_active:
            return
        if self._all_players_ready():
            if self.countdown_deadline is None:
                self.countdown_deadline = time.monotonic() + MATCH_COUNTDOWN_SECS
                self.last_countdown_sent = MATCH_COUNTDOWN_SECS + 1
                self._broadcast(
                    f"CHAT [SERVER]: All players ready! Match starts in {MATCH_COUNTDOWN_SECS}s..."
                )
        else:
            self._cancel_countdown()

    def _cancel_countdown(self) -> None:
        if self.countdown_deadline is not None:
            self.countdown_deadline = None
            self.last_countdown_sent = 0
            self._broadcast("COUNTDOWN 0")

    def _update_countdown(self) -> None:
        if self.match_active or self.countdown_deadline is None:
            return
        if not self._all_players_ready():
            self._cancel_countdown()
            return

        remaining = self.countdown_deadline - time.monotonic()
        if remaining <= 0:
            self.countdown_deadline = None
            self.last_countdown_sent = 0
            self._start_match()
            return

        sec = int(remaining) + 1
        if sec < self.last_countdown_sent:
            self.last_countdown_sent = sec
            self._broadcast(f"COUNTDOWN {sec}")

    def _start_match(self) -> None:
        self.match_active = True
        players_meta: Dict[int, Tuple[str, Tuple[str, int]]] = {}
        for s in self.sessions.values():
            assert s.nick is not None and s.udp_port is not None
            players_meta[s.player_id] = (s.nick, (s.addr[0], s.udp_port))

        self.on_match_start(players_meta)
        self._broadcast(f"START {ARENA_WIDTH} {ARENA_HEIGHT}")
        self._broadcast("CHAT [SERVER]: Match started! Good luck.")
        self.log(f"Match started with players: {list(players_meta.keys())}")

    def _drain_internal_events(self) -> None:
        while True:
            try:
                evt_type, payload = self._internal_events.get_nowait()
            except queue.Empty:
                break

            if evt_type == "GAMEOVER":
                winner_id, winner_nick = payload
                self.match_active = False
                for s in self.sessions.values():
                    s.ready = False
                self._broadcast(f"GAMEOVER {winner_id} {winner_nick}")
                self._broadcast(
                    f"CHAT [SERVER]: Match over! Winner: {winner_nick}. Press R to ready up again."
                )
                self._broadcast_lobby()
                self.log(f"Match ended. Winner: P{winner_id} ({winner_nick})")
