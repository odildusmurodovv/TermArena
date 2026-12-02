"""
TermArena — Authoritative 30 Hz UDP Game Loop, Physics, and Hit Detection.

Team Members:
  - Dusmurodov Odiljon (25013465)
  - <Teammate 2 Name> (<Student ID>)
  - <Teammate 3 Name> (<Student ID>)
"""

from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

from common.protocol import (
    DIR_DELTAS,
    DIR_DOWN,
    DIR_LEFT,
    DIR_RIGHT,
    DIR_UP,
    FIRE_COOLDOWN_TICKS,
    HIT_SCORE,
    INITIAL_HP,
    KEY_DOWN,
    KEY_LEFT,
    KEY_RIGHT,
    KEY_SHOOT,
    KEY_UP,
    KILL_SCORE,
    MOVE_COOLDOWN_TICKS,
    PROJECTILE_DAMAGE,
    SPAWN_POINTS,
    TICK_DURATION,
    PlayerSnapshot,
    ProjectileSnapshot,
    is_wall,
    pack_world_snapshot,
    unpack_client_input,
)


@dataclass
class PlayerEntity:
    player_id: int
    nick: str
    udp_addr: Tuple[str, int]
    x: int
    y: int
    facing: int
    hp: int = INITIAL_HP
    score: int = 0
    alive: bool = True
    move_cd: int = 0
    fire_cd: int = 0
    pending_keys: int = 0


@dataclass
class ProjectileEntity:
    owner_id: int
    x: int
    y: int
    direction: int


class UDPEngine:
    """
    Runs a fixed-timestep 30 Hz authoritative simulation using monotonic clock
    drift compensation. Validates binary UDP inputs with CRC32 and sequence
    numbers, computes movement/collisions, and broadcasts world snapshots.
    """

    def __init__(
        self,
        host: str,
        port: int,
        on_match_over: Callable[[int, str], None],
        debug: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.on_match_over = on_match_over
        self.debug = debug

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.setblocking(False)

        self._lock = threading.Lock()
        self._running = False
        self.match_active = False

        self.players: Dict[int, PlayerEntity] = {}
        self.projectiles: List[ProjectileEntity] = []
        self.last_client_seq: Dict[int, int] = {}

        # Monotonic server UDP sequence counter across the lifetime of the server
        self.server_seq: int = 0
        self.match_tick: int = 0
        self.corrupted_dropped: int = 0
        self.stale_dropped: int = 0

    def log(self, msg: str) -> None:
        if self.debug:
            print(f"[UDP] {msg}", flush=True)

    # ------------------------------------------------------------------
    # Thread-Safe Lifecycle Hooks Called from TCPLobbyServer
    # ------------------------------------------------------------------
    def start_match(self, players_meta: Dict[int, Tuple[str, Tuple[str, int]]]) -> None:
        with self._lock:
            self.players.clear()
            self.projectiles.clear()
            self.match_tick = 0
            for pid, (nick, udp_addr) in sorted(players_meta.items()):
                sx, sy, sdir = SPAWN_POINTS[pid]
                self.players[pid] = PlayerEntity(
                    player_id=pid,
                    nick=nick,
                    udp_addr=udp_addr,
                    x=sx,
                    y=sy,
                    facing=sdir,
                )
            self.match_active = True
            self._broadcast_snapshot_locked()

    def update_player_endpoint(self, player_id: int, udp_addr: Tuple[str, int]) -> None:
        with self._lock:
            self.last_client_seq[player_id] = 0
            if player_id in self.players:
                self.players[player_id].udp_addr = udp_addr

    def remove_player(self, player_id: int) -> None:
        winner: Optional[Tuple[int, str]] = None
        with self._lock:
            self.last_client_seq.pop(player_id, None)
            if player_id in self.players:
                self.players[player_id].alive = False
                self.players[player_id].hp = 0
                del self.players[player_id]
            if self.match_active:
                winner = self._check_win_condition_locked()
        if winner is not None:
            self.on_match_over(*winner)

    def stop(self) -> None:
        self._running = False

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    # ------------------------------------------------------------------
    # Fixed-Timestep 30 Hz Main Loop
    # ------------------------------------------------------------------
    def run(self) -> None:
        self._running = True
        print(f"[Server] UDP game engine listening on {self.host}:{self.port} (30 Hz)", flush=True)
        next_tick = time.monotonic()

        try:
            while self._running:
                self._drain_udp_inputs()

                now = time.monotonic()
                if now < next_tick:
                    time.sleep(min(next_tick - now, 0.004))
                    continue

                # Drift compensation: clamp catch-up if stalled by OS scheduling
                if now - next_tick > 0.25:
                    next_tick = now

                winner = self._step_simulation()
                if winner is not None:
                    self.on_match_over(*winner)

                next_tick += TICK_DURATION
        finally:
            self.close()

    # ------------------------------------------------------------------
    # UDP Input Reception & Validation (CRC32 + Sequence Filtering)
    # ------------------------------------------------------------------
    def _drain_udp_inputs(self) -> None:
        while True:
            try:
                data, addr = self.sock.recvfrom(1024)
            except BlockingIOError:
                break
            except OSError:
                break

            unpacked = unpack_client_input(data)
            if unpacked is None:
                self.corrupted_dropped += 1
                continue

            player_id, seq, keys = unpacked
            with self._lock:
                if not self.match_active or player_id not in self.players:
                    continue

                last_seq = self.last_client_seq.get(player_id, 0)
                if seq <= last_seq:
                    self.stale_dropped += 1
                    continue

                self.last_client_seq[player_id] = seq
                player = self.players[player_id]
                # Keep UDP return endpoint aligned with the sender's actual NAT/ephemeral socket
                player.udp_addr = addr
                player.pending_keys |= keys

    # ------------------------------------------------------------------
    # Authoritative Physics, Collision, & State Broadcast
    # ------------------------------------------------------------------
    def _step_simulation(self) -> Optional[Tuple[int, str]]:
        with self._lock:
            if not self.match_active:
                return None

            self.match_tick += 1
            self._process_player_inputs_locked()
            self._advance_projectiles_locked()
            self._broadcast_snapshot_locked()

            if self.debug and self.match_tick % 90 == 0:
                self.log(
                    f"Tick={self.match_tick} Players={len(self.players)} "
                    f"Projectiles={len(self.projectiles)} "
                    f"Dropped(stale={self.stale_dropped}, crc={self.corrupted_dropped})"
                )

            return self._check_win_condition_locked()

    def _process_player_inputs_locked(self) -> None:
        for player in self.players.values():
            if player.move_cd > 0:
                player.move_cd -= 1
            if player.fire_cd > 0:
                player.fire_cd -= 1

            keys = player.pending_keys
            player.pending_keys = 0
            if not player.alive or keys == 0:
                continue

            move_dir: Optional[int] = None
            if keys & KEY_UP:
                move_dir = DIR_UP
            elif keys & KEY_DOWN:
                move_dir = DIR_DOWN
            elif keys & KEY_LEFT:
                move_dir = DIR_LEFT
            elif keys & KEY_RIGHT:
                move_dir = DIR_RIGHT

            if move_dir is not None:
                player.facing = move_dir
                if player.move_cd == 0:
                    dx, dy = DIR_DELTAS[move_dir]
                    nx, ny = player.x + dx, player.y + dy
                    if not is_wall(nx, ny) and not self._cell_occupied_locked(nx, ny, player.player_id):
                        player.x = nx
                        player.y = ny
                        player.move_cd = MOVE_COOLDOWN_TICKS

            if (keys & KEY_SHOOT) and player.fire_cd == 0:
                self._spawn_projectile_locked(player)
                player.fire_cd = FIRE_COOLDOWN_TICKS

    def _cell_occupied_locked(self, x: int, y: int, ignore_pid: int) -> bool:
        for other in self.players.values():
            if other.player_id != ignore_pid and other.alive and other.x == x and other.y == y:
                return True
        return False

    def _spawn_projectile_locked(self, shooter: PlayerEntity) -> None:
        dx, dy = DIR_DELTAS[shooter.facing]
        nx, ny = shooter.x + dx, shooter.y + dy
        if is_wall(nx, ny):
            return
        # Immediate point-blank hit check
        if self._apply_hit_if_any_locked(shooter.player_id, nx, ny):
            return
        self.projectiles.append(
            ProjectileEntity(owner_id=shooter.player_id, x=nx, y=ny, direction=shooter.facing)
        )

    def _advance_projectiles_locked(self) -> None:
        survivors: List[ProjectileEntity] = []
        for proj in self.projectiles:
            # Check current cell first (prevents tunneling if a player stepped onto projectile)
            if self._apply_hit_if_any_locked(proj.owner_id, proj.x, proj.y):
                continue

            dx, dy = DIR_DELTAS[proj.direction]
            nx, ny = proj.x + dx, proj.y + dy
            if is_wall(nx, ny):
                continue
            if self._apply_hit_if_any_locked(proj.owner_id, nx, ny):
                continue

            proj.x = nx
            proj.y = ny
            survivors.append(proj)
        self.projectiles = survivors

    def _apply_hit_if_any_locked(self, owner_id: int, x: int, y: int) -> bool:
        for target in self.players.values():
            if target.player_id == owner_id or not target.alive:
                continue
            if target.x == x and target.y == y:
                target.hp = max(0, target.hp - PROJECTILE_DAMAGE)
                shooter = self.players.get(owner_id)
                if shooter is not None:
                    shooter.score += HIT_SCORE
                if target.hp == 0:
                    target.alive = False
                    if shooter is not None:
                        shooter.score += KILL_SCORE
                return True
        return False

    def _check_win_condition_locked(self) -> Optional[Tuple[int, str]]:
        alive_players = [p for p in self.players.values() if p.alive]
        if len(alive_players) <= 1:
            self.match_active = False
            if len(alive_players) == 1:
                winner = alive_players[0]
                return winner.player_id, winner.nick
            if self.players:
                # Simultaneous elimination: highest score wins
                winner = max(self.players.values(), key=lambda p: p.score)
                return winner.player_id, winner.nick
            return 0, "None"
        return None

    def _broadcast_snapshot_locked(self) -> None:
        self.server_seq += 1
        player_snaps = [
            PlayerSnapshot(
                player_id=p.player_id,
                x=p.x,
                y=p.y,
                facing=p.facing,
                hp=p.hp,
                score=p.score,
                alive=p.alive,
            )
            for p in sorted(self.players.values(), key=lambda x: x.player_id)
        ]
        proj_snaps = [
            ProjectileSnapshot(
                owner_id=b.owner_id,
                x=b.x,
                y=b.y,
                direction=b.direction,
            )
            for b in self.projectiles
        ]
        packet = pack_world_snapshot(self.server_seq, self.match_tick, player_snaps, proj_snaps)

        for p in self.players.values():
            try:
                self.sock.sendto(packet, p.udp_addr)
            except OSError:
                pass
