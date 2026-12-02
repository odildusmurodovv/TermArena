"""
TermArena — Shared Protocol Constants, TCP Stream Framing, and Binary UDP Codecs.

Team Members:
  - Dusmurodov Odiljon (25013465)
  - <Teammate 2 Name> (<Student ID>)
  - <Teammate 3 Name> (<Student ID>)
"""

from __future__ import annotations

import re
import struct
import zlib
from dataclasses import dataclass
from typing import List, Optional, Tuple

# ---------------------------------------------------------------------------
# Network & Simulation Constants
# ---------------------------------------------------------------------------
DEFAULT_TCP_PORT = 9000
DEFAULT_UDP_PORT = 9001

MIN_PLAYERS = 2
MAX_PLAYERS = 3

ARENA_WIDTH = 60
ARENA_HEIGHT = 20
TICK_RATE = 30
TICK_DURATION = 1.0 / TICK_RATE

INITIAL_HP = 100
PROJECTILE_DAMAGE = 25
HIT_SCORE = 10
KILL_SCORE = 50

MOVE_COOLDOWN_TICKS = 2   # ~15 cells/sec max movement speed
FIRE_COOLDOWN_TICKS = 8   # ~3.75 shots/sec max fire rate
MATCH_COUNTDOWN_SECS = 3

# ---------------------------------------------------------------------------
# Directions & Input Key Bitmasks
# ---------------------------------------------------------------------------
DIR_UP = 0
DIR_DOWN = 1
DIR_LEFT = 2
DIR_RIGHT = 3

DIR_DELTAS = {
    DIR_UP: (0, -1),
    DIR_DOWN: (0, 1),
    DIR_LEFT: (-1, 0),
    DIR_RIGHT: (1, 0),
}

DIR_SYMBOLS = {
    DIR_UP: "^",
    DIR_DOWN: "v",
    DIR_LEFT: "<",
    DIR_RIGHT: ">",
}

KEY_UP = 1 << 0
KEY_DOWN = 1 << 1
KEY_LEFT = 1 << 2
KEY_RIGHT = 1 << 3
KEY_SHOOT = 1 << 4

# ---------------------------------------------------------------------------
# Arena Static Layout (Shared by Server Physics & Client Renderer)
# Interior playable coordinates: x in [1, 58], y in [1, 18]
# ---------------------------------------------------------------------------
SPAWN_POINTS = {
    1: (4, 3, DIR_RIGHT),
    2: (55, 16, DIR_LEFT),
    3: (55, 3, DIR_LEFT),
}


def _build_obstacles() -> frozenset[Tuple[int, int]]:
    cells = set()
    # Symmetric vertical cover walls on left and right thirds
    for y in range(4, 9):
        cells.add((18, y))
        cells.add((41, y))
    for y in range(11, 16):
        cells.add((18, y))
        cells.add((41, y))
    # Central horizontal bunkers
    for x in range(26, 34):
        cells.add((x, 6))
        cells.add((x, 13))
    return frozenset(cells)


OBSTACLES: frozenset[Tuple[int, int]] = _build_obstacles()


def is_wall(x: int, y: int) -> bool:
    """Return True if (x, y) is an outer boundary wall or interior obstacle."""
    if x <= 0 or x >= ARENA_WIDTH - 1 or y <= 0 or y >= ARENA_HEIGHT - 1:
        return True
    return (x, y) in OBSTACLES


# ---------------------------------------------------------------------------
# TCP Control Plane Helpers (RFC 2812-Inspired \r\n Delimited Text Protocol)
# ---------------------------------------------------------------------------
TCP_DELIMITER = b"\r\n"
MAX_TCP_LINE_BYTES = 1024
NICK_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,16}$")


def is_valid_nick(nick: str) -> bool:
    return bool(NICK_PATTERN.match(nick))


def encode_tcp_line(line: str) -> bytes:
    """Encode a single protocol command/response strictly terminated by CRLF."""
    sanitized = line.replace("\r", " ").replace("\n", " ").strip()
    return sanitized.encode("utf-8") + TCP_DELIMITER


def extract_tcp_lines(recv_buf: bytearray) -> List[str]:
    """
    Extract all complete CRLF-delimited lines from a per-socket stream buffer.
    Handles TCP segment splitting and coalescing without losing partial bytes.
    """
    lines: List[str] = []
    while True:
        idx = recv_buf.find(TCP_DELIMITER)
        if idx == -1:
            break
        raw_line = bytes(recv_buf[:idx])
        del recv_buf[: idx + len(TCP_DELIMITER)]
        lines.append(raw_line.decode("utf-8", errors="replace").strip())
    return lines


def parse_tcp_command(line: str) -> Tuple[str, str]:
    """Split a TCP protocol line into (UPPERCASE_COMMAND, argument_string)."""
    parts = line.strip().split(" ", 1)
    cmd = parts[0].upper() if parts else ""
    arg = parts[1].strip() if len(parts) > 1 else ""
    return cmd, arg


# ---------------------------------------------------------------------------
# UDP Data Plane Binary Wire Format (Big-Endian '!' + Trailing CRC32)
# ---------------------------------------------------------------------------
# Common Packet Envelope:
#   Header:   !BBI  -> pkt_type (1B), player_id (1B), seq (4B uint32)
#   Payload:  variable bytes depending on pkt_type
#   Checksum: !I    -> CRC32 (4B uint32) over (Header + Payload)
# ---------------------------------------------------------------------------
PKT_CLIENT_INPUT = 0x01
PKT_WORLD_SNAPSHOT = 0x02

UDP_HEADER_STRUCT = struct.Struct("!BBI")
UDP_CRC_STRUCT = struct.Struct("!I")
INPUT_PAYLOAD_STRUCT = struct.Struct("!H")

# Snapshot payload: tick (uint32), num_players (uint8), num_projectiles (uint8)
SNAPSHOT_HEADER_STRUCT = struct.Struct("!IBB")
# Player record: player_id, x, y, facing, hp (uint16), score (uint16), alive
PLAYER_RECORD_STRUCT = struct.Struct("!BBBBHHB")
# Projectile record: owner_id, x, y, direction
PROJECTILE_RECORD_STRUCT = struct.Struct("!BBBB")


@dataclass(slots=True)
class PlayerSnapshot:
    player_id: int
    x: int
    y: int
    facing: int
    hp: int
    score: int
    alive: bool


@dataclass(slots=True)
class ProjectileSnapshot:
    owner_id: int
    x: int
    y: int
    direction: int


@dataclass(slots=True)
class WorldSnapshot:
    seq: int
    tick: int
    players: List[PlayerSnapshot]
    projectiles: List[ProjectileSnapshot]


def compute_crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def append_crc32(body: bytes) -> bytes:
    return body + UDP_CRC_STRUCT.pack(compute_crc32(body))


def verify_and_unpack_header(packet: bytes) -> Optional[Tuple[int, int, int, bytes]]:
    """
    Verify packet length and trailing CRC32 checksum.
    Returns (pkt_type, player_id, seq, payload_bytes) or None if corrupted.
    """
    min_len = UDP_HEADER_STRUCT.size + UDP_CRC_STRUCT.size
    if len(packet) < min_len:
        return None
    body = packet[: -UDP_CRC_STRUCT.size]
    (received_crc,) = UDP_CRC_STRUCT.unpack_from(packet, len(body))
    if compute_crc32(body) != received_crc:
        return None
    pkt_type, player_id, seq = UDP_HEADER_STRUCT.unpack_from(body, 0)
    payload = body[UDP_HEADER_STRUCT.size :]
    return pkt_type, player_id, seq, payload


def pack_client_input(player_id: int, seq: int, keys: int) -> bytes:
    """Serialize a 12-byte Client Input UDP datagram."""
    body = UDP_HEADER_STRUCT.pack(PKT_CLIENT_INPUT, player_id, seq) + INPUT_PAYLOAD_STRUCT.pack(
        keys & 0xFFFF
    )
    return append_crc32(body)


def unpack_client_input(packet: bytes) -> Optional[Tuple[int, int, int]]:
    """
    Validate CRC32 and unpack a Client Input datagram.
    Returns (player_id, seq, keys_mask) or None if invalid/corrupted.
    """
    parsed = verify_and_unpack_header(packet)
    if parsed is None:
        return None
    pkt_type, player_id, seq, payload = parsed
    if pkt_type != PKT_CLIENT_INPUT or len(payload) != INPUT_PAYLOAD_STRUCT.size:
        return None
    (keys,) = INPUT_PAYLOAD_STRUCT.unpack(payload)
    return player_id, seq, keys


def pack_world_snapshot(
    seq: int,
    tick: int,
    players: List[PlayerSnapshot],
    projectiles: List[ProjectileSnapshot],
) -> bytes:
    """Serialize the authoritative world state into a compact binary UDP datagram."""
    chunks = [
        UDP_HEADER_STRUCT.pack(PKT_WORLD_SNAPSHOT, 0, seq),
        SNAPSHOT_HEADER_STRUCT.pack(tick, len(players), len(projectiles)),
    ]
    for p in players:
        chunks.append(
            PLAYER_RECORD_STRUCT.pack(
                p.player_id,
                p.x,
                p.y,
                p.facing,
                p.hp,
                p.score,
                1 if p.alive else 0,
            )
        )
    for b in projectiles:
        chunks.append(PROJECTILE_RECORD_STRUCT.pack(b.owner_id, b.x, b.y, b.direction))
    return append_crc32(b"".join(chunks))


def unpack_world_snapshot(packet: bytes) -> Optional[WorldSnapshot]:
    """
    Validate CRC32 and unpack a Server World Snapshot datagram.
    Returns WorldSnapshot or None if invalid/corrupted.
    """
    parsed = verify_and_unpack_header(packet)
    if parsed is None:
        return None
    pkt_type, _server_id, seq, payload = parsed
    if pkt_type != PKT_WORLD_SNAPSHOT or len(payload) < SNAPSHOT_HEADER_STRUCT.size:
        return None

    tick, num_players, num_projectiles = SNAPSHOT_HEADER_STRUCT.unpack_from(payload, 0)
    offset = SNAPSHOT_HEADER_STRUCT.size
    expected_len = (
        offset
        + num_players * PLAYER_RECORD_STRUCT.size
        + num_projectiles * PROJECTILE_RECORD_STRUCT.size
    )
    if len(payload) != expected_len:
        return None

    players: List[PlayerSnapshot] = []
    for _ in range(num_players):
        pid, x, y, facing, hp, score, alive = PLAYER_RECORD_STRUCT.unpack_from(payload, offset)
        offset += PLAYER_RECORD_STRUCT.size
        players.append(
            PlayerSnapshot(
                player_id=pid,
                x=x,
                y=y,
                facing=facing,
                hp=hp,
                score=score,
                alive=bool(alive),
            )
        )

    projectiles: List[ProjectileSnapshot] = []
    for _ in range(num_projectiles):
        owner_id, x, y, direction = PROJECTILE_RECORD_STRUCT.unpack_from(payload, offset)
        offset += PROJECTILE_RECORD_STRUCT.size
        projectiles.append(
            ProjectileSnapshot(owner_id=owner_id, x=x, y=y, direction=direction)
        )

    return WorldSnapshot(seq=seq, tick=tick, players=players, projectiles=projectiles)
