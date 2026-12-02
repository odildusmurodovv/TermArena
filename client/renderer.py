"""
TermArena — Flicker-Free Curses 2D Terminal Renderer, Input Handler, and Live HUD.

Team Members:
  - Dusmurodov Odiljon (25013465)
  - <Teammate 2 Name> (<Student ID>)
  - <Teammate 3 Name> (<Student ID>)
"""

from __future__ import annotations

import curses
import os
import time
from typing import Dict, List, Optional

from common.protocol import (
    ARENA_HEIGHT,
    ARENA_WIDTH,
    DIR_SYMBOLS,
    INITIAL_HP,
    KEY_DOWN,
    KEY_LEFT,
    KEY_RIGHT,
    KEY_SHOOT,
    KEY_UP,
    OBSTACLES,
    WorldSnapshot,
)
from client.net_client import LobbyPlayer, NetClient, NetworkTelemetry

MIN_TERM_COLS = 64
MIN_TERM_ROWS = 28
RENDER_DT = 1.0 / 30.0


class TermArenaRenderer:
    """
    Curses-based UI loop handling lobby view, 2D arena rendering, live telemetry
    HUD, chat input mode, and clean terminal restoration.
    """

    def __init__(self, net_client: NetClient) -> None:
        self.net = net_client
        self.chat_mode = False
        self.chat_buffer = ""
        self.has_colors = False

    def run(self) -> None:
        # Remove the default 1-second curses delay when pressing ESC
        os.environ.setdefault("ESCDELAY", "25")
        curses.wrapper(self._curses_main)

    def _init_curses(self, stdscr: "curses._CursesWindow") -> None:
        stdscr.nodelay(True)
        stdscr.keypad(True)
        try:
            curses.curs_set(0)
        except curses.error:
            pass

        if curses.has_colors():
            try:
                curses.start_color()
                curses.use_default_colors()
                curses.init_pair(1, curses.COLOR_CYAN, -1)     # P1
                curses.init_pair(2, curses.COLOR_MAGENTA, -1)  # P2
                curses.init_pair(3, curses.COLOR_GREEN, -1)    # P3
                curses.init_pair(4, curses.COLOR_RED, -1)      # Projectiles / Alerts
                curses.init_pair(5, curses.COLOR_YELLOW, -1)   # Headers / Highlights
                curses.init_pair(6, curses.COLOR_WHITE, -1)    # Walls / Normal
                self.has_colors = True
            except curses.error:
                self.has_colors = False

    def _color(self, pair_id: int, bold: bool = False) -> int:
        attr = curses.color_pair(pair_id) if self.has_colors else 0
        if bold:
            attr |= curses.A_BOLD
        return attr

    @staticmethod
    def _safe_addstr(
        win: "curses._CursesWindow", y: int, x: int, text: str, attr: int = 0
    ) -> None:
        max_y, max_x = win.getmaxyx()
        if y < 0 or y >= max_y or x < 0 or x >= max_x - 1:
            return
        clipped = text[: max_x - x - 1]
        if not clipped:
            return
        try:
            win.addstr(y, x, clipped, attr)
        except curses.error:
            pass

    def _curses_main(self, stdscr: "curses._CursesWindow") -> None:
        self._init_curses(stdscr)

        while True:
            frame_start = time.monotonic()

            self.net.poll_udp()
            self.net.maybe_send_ping()

            (
                connected,
                disconnect_reason,
                my_pid,
                my_nick,
                in_match,
                countdown,
                last_winner,
                status_notice,
                lobby_players,
                chat_log,
                snapshot,
                telemetry,
            ) = self.net.get_render_state()

            # Drain all pending keyboard events in this frame
            should_quit, keys_mask = self._process_keyboard(stdscr, connected, in_match)
            if should_quit:
                break
            if keys_mask != 0 and in_match:
                self.net.send_input(keys_mask)

            # Render frame using double-buffered noutrefresh + doupdate
            stdscr.erase()
            max_y, max_x = stdscr.getmaxyx()

            if max_x < MIN_TERM_COLS or max_y < MIN_TERM_ROWS:
                self._safe_addstr(
                    stdscr,
                    1,
                    2,
                    f"Terminal too small ({max_x}x{max_y}).",
                    self._color(4, bold=True),
                )
                self._safe_addstr(
                    stdscr,
                    2,
                    2,
                    f"Please resize to at least {MIN_TERM_COLS}x{MIN_TERM_ROWS} (Q to quit).",
                    self._color(5),
                )
            elif not connected:
                self._render_disconnected(stdscr, disconnect_reason)
            elif in_match:
                self._render_arena(
                    stdscr,
                    my_pid,
                    lobby_players,
                    snapshot,
                    chat_log,
                    telemetry,
                )
            else:
                self._render_lobby(
                    stdscr,
                    my_pid,
                    my_nick,
                    lobby_players,
                    countdown,
                    last_winner,
                    status_notice,
                    chat_log,
                    telemetry,
                )

            stdscr.noutrefresh()
            curses.doupdate()

            elapsed = time.monotonic() - frame_start
            remaining = RENDER_DT - elapsed
            if remaining > 0:
                time.sleep(remaining)

    # ------------------------------------------------------------------
    # Keyboard Input Processing
    # ------------------------------------------------------------------
    def _process_keyboard(
        self, stdscr: "curses._CursesWindow", connected: bool, in_match: bool
    ) -> tuple[bool, int]:
        keys_mask = 0
        while True:
            ch = stdscr.getch()
            if ch == -1:
                break
            if ch == curses.KEY_RESIZE:
                continue

            if not connected:
                if ch in (ord("q"), ord("Q")):
                    return True, 0
                continue

            if self.chat_mode:
                if ch in (10, 13, curses.KEY_ENTER):
                    self.net.send_chat(self.chat_buffer)
                    self.chat_buffer = ""
                    self.chat_mode = False
                elif ch == 27:  # ESC
                    self.chat_buffer = ""
                    self.chat_mode = False
                elif ch in (8, 127, curses.KEY_BACKSPACE):
                    self.chat_buffer = self.chat_buffer[:-1]
                elif 32 <= ch <= 126 and len(self.chat_buffer) < 80:
                    self.chat_buffer += chr(ch)
                continue

            if ch in (ord("q"), ord("Q")):
                return True, 0
            if ch in (ord("t"), ord("T")):
                self.chat_mode = True
                self.chat_buffer = ""
                continue

            if not in_match:
                if ch in (ord("r"), ord("R")):
                    self.net.toggle_ready()
            else:
                if ch in (ord("w"), ord("W"), curses.KEY_UP):
                    keys_mask |= KEY_UP
                elif ch in (ord("s"), ord("S"), curses.KEY_DOWN):
                    keys_mask |= KEY_DOWN
                elif ch in (ord("a"), ord("A"), curses.KEY_LEFT):
                    keys_mask |= KEY_LEFT
                elif ch in (ord("d"), ord("D"), curses.KEY_RIGHT):
                    keys_mask |= KEY_RIGHT
                elif ch == ord(" "):
                    keys_mask |= KEY_SHOOT

        return False, keys_mask

    # ------------------------------------------------------------------
    # Views
    # ------------------------------------------------------------------
    def _render_disconnected(self, stdscr: "curses._CursesWindow", reason: str) -> None:
        self._safe_addstr(stdscr, 2, 2, "=== TERM ARENA — DISCONNECTED ===", self._color(4, bold=True))
        self._safe_addstr(stdscr, 4, 2, reason or "Connection closed.", self._color(6))
        self._safe_addstr(stdscr, 6, 2, "Press [Q] to exit cleanly.", self._color(5))

    def _render_lobby(
        self,
        stdscr: "curses._CursesWindow",
        my_pid: int,
        my_nick: str,
        lobby_players: List[LobbyPlayer],
        countdown: int,
        last_winner: str,
        status_notice: str,
        chat_log: List[str],
        telemetry: NetworkTelemetry,
    ) -> None:
        self._safe_addstr(
            stdscr,
            0,
            2,
            f"=== TERM ARENA — LOBBY ===   You: {my_nick} (P{my_pid})   RTT: {telemetry.rtt_ms:.0f}ms",
            self._color(5, bold=True),
        )

        # Match countdown / winner banner
        if countdown > 0:
            self._safe_addstr(
                stdscr,
                2,
                2,
                f">>> MATCH STARTING IN {countdown}... <<<",
                self._color(3, bold=True),
            )
        elif last_winner:
            self._safe_addstr(
                stdscr,
                2,
                2,
                f">>> LAST MATCH WINNER: {last_winner} <<<",
                self._color(5, bold=True),
            )
        elif status_notice:
            self._safe_addstr(stdscr, 2, 2, status_notice, self._color(6))

        # Connected Players Roster
        self._safe_addstr(stdscr, 4, 2, "CONNECTED PLAYERS (Need 2-3 players, all READY):", self._color(5))
        self._safe_addstr(stdscr, 5, 2, "-" * 58, self._color(6))

        row = 6
        for lp in sorted(lobby_players, key=lambda p: p.player_id):
            you_tag = " (YOU)" if lp.player_id == my_pid else ""
            status_str = "[READY]  " if lp.ready else "[WAITING]"
            status_col = self._color(3, bold=True) if lp.ready else self._color(4)
            self._safe_addstr(
                stdscr,
                row,
                4,
                f"P{lp.player_id}  {lp.nick:<16}{you_tag:<7}",
                self._color(lp.player_id, bold=True),
            )
            self._safe_addstr(stdscr, row, 34, status_str, status_col)
            row += 1

        if not lobby_players:
            self._safe_addstr(stdscr, row, 4, "Waiting for lobby roster from server...", self._color(6))

        # Scrolling Chat Log
        chat_top = 11
        self._safe_addstr(stdscr, chat_top, 2, "LOBBY CHAT:", self._color(5))
        self._safe_addstr(stdscr, chat_top + 1, 2, "-" * 58, self._color(6))

        max_lines = 10
        recent_chat = chat_log[-max_lines:]
        for idx, line in enumerate(recent_chat):
            self._safe_addstr(stdscr, chat_top + 2 + idx, 2, line, self._color(6))

        # Input / Help Footer
        footer_y = chat_top + max_lines + 3
        self._render_chat_or_help_bar(
            stdscr,
            footer_y,
            "[R] Toggle Ready   [T] Type Chat   [Q] Quit",
        )

    def _render_arena(
        self,
        stdscr: "curses._CursesWindow",
        my_pid: int,
        lobby_players: List[LobbyPlayer],
        snapshot: Optional[WorldSnapshot],
        chat_log: List[str],
        telemetry: NetworkTelemetry,
    ) -> None:
        nick_map: Dict[int, str] = {lp.player_id: lp.nick for lp in lobby_players}

        # Row 0-2: Live Player HUD (Nicknames, HP Bars, Scores)
        self._safe_addstr(stdscr, 0, 2, "=== TERM ARENA — LIVE MATCH ===", self._color(5, bold=True))
        if snapshot is not None:
            hud_x = 2
            for p in snapshot.players:
                name = nick_map.get(p.player_id, f"P{p.player_id}")
                you = "*" if p.player_id == my_pid else ""
                filled = int((p.hp / INITIAL_HP) * 6)
                hp_bar = "#" * filled + "-" * (6 - filled)
                state = f"[{hp_bar}] {p.hp:3d} S:{p.score}" if p.alive else "[  KO  ]   0 S:" + str(p.score)
                label = f"P{p.player_id}{you} {name[:7]}:{state}"
                attr = self._color(p.player_id, bold=True) if p.alive else self._color(4)
                self._safe_addstr(stdscr, 1, hud_x, label, attr)
                hud_x += max(len(label) + 2, 24)
        else:
            self._safe_addstr(stdscr, 1, 2, "Syncing UDP world state...", self._color(5))

        # Row 3..22: 2D Arena Grid (60x20)
        offset_y = 3
        offset_x = 2

        # Outer border
        horiz_border = "#" * ARENA_WIDTH
        self._safe_addstr(stdscr, offset_y, offset_x, horiz_border, self._color(6))
        self._safe_addstr(stdscr, offset_y + ARENA_HEIGHT - 1, offset_x, horiz_border, self._color(6))
        for y in range(1, ARENA_HEIGHT - 1):
            self._safe_addstr(stdscr, offset_y + y, offset_x, "#", self._color(6))
            self._safe_addstr(stdscr, offset_y + y, offset_x + ARENA_WIDTH - 1, "#", self._color(6))

        # Static interior obstacles
        for ox, oy in OBSTACLES:
            self._safe_addstr(stdscr, offset_y + oy, offset_x + ox, "#", self._color(6, bold=True))

        # Dynamic entities from latest authoritative UDP snapshot
        if snapshot is not None:
            for proj in snapshot.projectiles:
                self._safe_addstr(
                    stdscr,
                    offset_y + proj.y,
                    offset_x + proj.x,
                    "*",
                    self._color(4, bold=True),
                )
            for p in snapshot.players:
                if not p.alive:
                    self._safe_addstr(
                        stdscr,
                        offset_y + p.y,
                        offset_x + p.x,
                        "X",
                        self._color(4),
                    )
                    continue
                symbol = DIR_SYMBOLS.get(p.facing, "@")
                self._safe_addstr(
                    stdscr,
                    offset_y + p.y,
                    offset_x + p.x,
                    symbol,
                    self._color(p.player_id, bold=True),
                )

        # Row 24: Live UDP Telemetry HUD
        tick_str = str(snapshot.tick) if snapshot else "0"
        stats_line = (
            f"UDP | Tick:{tick_str} | TX:{telemetry.packets_sent} RX:{telemetry.packets_recv} "
            f"| OOO:{telemetry.packets_dropped_ooo} CRC:{telemetry.packets_corrupted} "
            f"| Loss:{telemetry.loss_percent:.1f}% | RTT:{telemetry.rtt_ms:.0f}ms"
        )
        self._safe_addstr(stdscr, offset_y + ARENA_HEIGHT + 1, 2, stats_line, self._color(5))

        # Row 25: Latest Chat Line
        latest_chat = chat_log[-1] if chat_log else ""
        self._safe_addstr(stdscr, offset_y + ARENA_HEIGHT + 2, 2, f"Chat: {latest_chat}", self._color(6))

        # Row 26: Chat Input / Controls Bar
        self._render_chat_or_help_bar(
            stdscr,
            offset_y + ARENA_HEIGHT + 3,
            "[WASD/Arrows] Move   [SPACE] Shoot   [T] Chat   [Q] Quit",
        )

    def _render_chat_or_help_bar(
        self, stdscr: "curses._CursesWindow", y: int, default_help: str
    ) -> None:
        if self.chat_mode:
            self._safe_addstr(
                stdscr,
                y,
                2,
                f"CHAT (Enter=Send, ESC=Cancel)> {self.chat_buffer}_",
                self._color(3, bold=True),
            )
        else:
            self._safe_addstr(stdscr, y, 2, default_help, self._color(5))
