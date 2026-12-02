# TermArena
# TermArena — Multiplayer Terminal Battle Arena

A real-time multiplayer 2D battle arena rendered directly in the terminal, built from scratch using raw **TCP** and **UDP** socket APIs in Python.

Designed and implemented for **Computer Networks**.

---

## Team Information & Contributions

- **Team 7**
- **Repository:** `https://github.com/odildusmurodovv/<repo-name>`

| Name | Student ID | Assigned Module | Specific Contributions (Individual Score Breakdown) |
| :--- | :--- | :--- | :--- |
| **Dusmurodov Odiljon** | `25013465` | **UDP Game Engine & Binary Protocol** (`server/udp_engine.py`, `server/main.py`) | • Designed the big-endian binary UDP wire format (`struct`) and checksum validation<br>• Implemented the fixed-timestep 30 Hz authoritative server game loop<br>• Built sequence-number packet filtering (`seq > last_seq`) to drop stale datagrams<br>• Implemented server-side player movement, arena collision physics, projectile hitboxes, and HP/score state |
| **Amirov Ozodbek** | `24013629` | **TCP Lobby Server & Stream Framing** (`server/tcp_lobby.py`, `common/protocol.py`) | • Implemented the non-blocking multi-client TCP server using `selectors`<br>• Built per-socket `\r\n` stream buffering to resolve TCP packet splitting and coalescing<br>• Implemented RFC 2812-inspired lobby commands (`NICK`, `UDP_PORT`, `READY`, `CHAT`, `QUIT`)<br>• Managed player registration, lobby roster broadcasts, match start synchronization, and game-over states |
| **Khasanov Muhammadkhon** | `25013452` | **Client Networking & Terminal UI** (`client/main.py`, `client/net_client.py`, `client/renderer.py`) | • Built the dual-socket client architecture (background TCP listener thread + non-blocking UDP socket)<br>• Implemented smooth flicker-free 2D terminal rendering using `curses`<br>• Built non-blocking keyboard input capture (`WASD`, `SPACE`, `R`, `T`, `Q`)<br>• Added live HUD telemetry displaying player HP, scores, lobby readiness, and UDP packet stats |

---

## Network Architecture & Protocol Design

TermArena uses a **hybrid TCP + UDP architecture** so each transport protocol handles the workload suited to its guarantees:

```text
+-------------------+                              +-------------------+
|   Client (1..3)   |                              |   Arena Server    |
|                   |  --- TCP (Port 9000) ----->  |  (selectors loop) |
|  - curses UI      |  <-- IRC-style Lobby/Chat -  |  - Lobby State    |
|  - Keyboard Input |                              |  - Chat Broadcast |
|  - Dual Sockets   |  --- UDP (Port 9001) ----->  |  (30 Hz Tick)     |
|                   |  <-- Binary State Snapshots  |  - Physics/Hits   |
+-------------------+                              +-------------------+
