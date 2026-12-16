# MINI RFC — RMSH: Reliable Job Dispatch & Aggregation Protocol

**Course:** CSE361 — Computer Networking (Fall 2026)  
**Project:** Project 2 — RJDAP (Distributed Fleet Defense) | Phase 2 Draft (Sections 1–7)  
**Submitted to:** Dr. Kareem Ahmed Awad, Eng. Miriam Hany  
**Submitted by (Team 24):**
- Hana Tamer Ismaeil — 24P0336
- Raghad Mohamed ElSherif — 24P0044
- Salma Mohamed ElSherif — 24P0012
- Mohamed Kareem Kamal — 24P0047

---

## 1. Introduction

### 1.1 Purpose and use case
RMSH (Reliable Job Dispatch & Aggregation Protocol, Fleet Defense profile), version 1, lets one Command Hub distribute small, stateless computation tasks to a pool of Workers over UDP and collect the results. Each result must be counted **exactly once**, even when packets are lost, delayed, duplicated, reordered, corrupted, or when a Worker crashes mid-execution. In the course scenario, each task is a SHA-256 hash search over a numeric range `[start, end)`. The computation is intentionally simple so the protocol behavior is the main focus.

### 1.2 Why a new protocol
Plain UDP provides no delivery guarantee, ordering, or duplicate protection. If the Hub only sent tasks and counted replies, a lost packet or crashed Worker would leave a task unfinished, and a retransmitted result would be counted twice. TCP hides packet loss inside a byte stream, adds per-connection state, and does not let the application reassign an unacknowledged task to a different Worker. RMSH adds only what distributed task execution needs: a compact task-oriented header, per-result acknowledgements, duplicate suppression keyed by `Task_ID`, timeout and heartbeat-based task reassignment, and payload fragmentation.

### 1.3 Assumptions and constraints

| Item | Value |
|---|---|
| Transport | UDP over IPv4 only. No TCP. Python 3 standard library only (`socket`, `struct`, `zlib`, `hashlib`). |
| Payload limit | At most 512 bytes of payload per datagram. Largest datagram = 18 + 512 = 530 bytes (below 1500-byte MTU, avoiding IP fragmentation). |
| Scale | 1 Command Hub, at least 4 concurrent Workers, at least 1,000 tasks per run. |
| Network | Packets may be lost, delayed, duplicated, or reordered (tested with Linux `netem` and Windows Clumsy). |
| Corruption | Accidental bit errors are detected by CRC32. Cryptographic authentication/encryption is out of scope. |
| Clocks | Hub and Workers do not share a synchronized clock. The header carries no wall-clock timestamps. |
| Concurrency | Each Worker executes at most one task at a time. The Hub runs a single event loop on one UDP socket. |

### 1.4 Terminology
- **Command Hub (Hub):** The central server owning the task queue, worker registry, and accepted results table.
- **Worker:** A compute client that joins the Hub, computes assigned tasks, sends heartbeats, and returns results.
- **Task:** One unit of work identified by `Task_ID` (`1..N`). Task `i` searches integers in `[(i-1)*2000, i*2000)`.
- **Attempt:** One dispatch of a task. `Attempt_Num` starts at `1` on first dispatch and increments by `1` whenever the task is requeued and reassigned.

### 1.5 Original mechanisms and difference from known protocols
RMSH includes two original mechanisms tailored for distributed job dispatch:

1. **Dispatch-as-ACK:** The Hub only dispatches a Worker's next task after accepting and storing its previous result. Therefore, receiving a `TASK_DISPATCH` for a new `Task_ID` while waiting for an acknowledgement proves the Hub received the previous result. The Worker treats the new `TASK_DISPATCH` as an implicit acknowledgement, avoiding unnecessary retransmissions when an `ACK_RESULT` is lost.
2. **Compute-aware adaptive timeout:** Each Worker measures its local compute duration in microseconds and appends it to `TASK_RESULT` (signaled by `FLAG_COMPUTE_TIME`, bit 2). The Hub subtracts the reported compute time from total response time to isolate a network-only RTT sample, updates per-Worker smoothed RTT (`SRTT`) and deviation (`RTTDEV`), and sets the reassignment timeout to `SRTT + 4 * RTTDEV + compute_est` (clamped to `[min_timeout, max_timeout]`). This keeps failover fast on LAN while adapting cleanly to high-delay links (such as 150 ms outbound delay) without false reassignments.

**How RMSH differs from known protocols:**
- **TCP (RFC 9293):** Connection-oriented byte stream with cumulative ACKs and congestion control; cannot transparently move an in-flight unit of work to another host. RMSH is message-oriented and tracks reliability per `Task_ID` across a pool of Workers.
- **TFTP (RFC 1350):** Lock-step request/reply over UDP between two fixed endpoints, with no worker registry, heartbeats, cross-host reassignment, or duplicate result aggregation.
- **CoAP confirmable messages (RFC 7252):** Uses ACK/retransmission and duplicate detection per `Message ID` between two peers. RMSH deduplicates by `Task_ID` across multiple `Worker_ID`s and `Attempt_Num`s, and adds Dispatch-as-ACK and compute-aware adaptive timeouts.

---

## 2. Protocol Architecture

### 2.1 Entities
- **Command Hub:** Binds a single UDP port (default `12000`). Maintains:
  - `TaskQueue`: pending deque, dispatch attempt counter, and `done` set.
  - `WorkerRegistry`: per-Worker address, `Worker_ID`, `alive` flag, `last_seen`, `current_task`, `dispatch_time`, consecutive `timeouts`, and `SRTT`/`RTTDEV`/`compute_est`.
  - `Reassembler`: per-message fragment buffer for payloads > 512 bytes.
  - `results`: table keyed by `Task_ID` enforcing exactly-once storage.
- **Worker:** Sends `WORKER_JOIN`, receives its assigned `Worker_ID` in `JOIN_ACK`, starts a background `HEARTBEAT` timer (every 1.0 s), and loops: receive `TASK_DISPATCH` → compute SHA-256 search → send `TASK_RESULT` (with compute duration) → wait for `ACK_RESULT` or next `TASK_DISPATCH`.

Every incoming datagram is validated on arrival (Section 3.5); invalid or corrupted datagrams are silently dropped and recovered by timers.

### 2.2 Message flows

**Join (INIT exchange):**

| Step | Direction / Message | Hub or Worker Action |
|---|---|---|
| 1 | Worker → Hub: `WORKER_JOIN (Worker_ID=0)` | Hub registers sender address and assigns `Worker_ID = N` (repeated joins from the same address return the same `N`). |
| 2 | Hub → Worker: `JOIN_ACK (Worker_ID=N)` | Worker stores `Worker_ID` and starts the heartbeat thread. |
| 3 | Hub → Worker: `TASK_DISPATCH (Task 1, Attempt 1)` | Hub dispatches the first available pending task. |

**Normal task exchange (DATA exchange):**

| Step | Direction / Message | Hub or Worker Action |
|---|---|---|
| 1 | Hub → Worker: `TASK_DISPATCH (Task k, Attempt 1)` | Worker unpacks `(start, end, target_digest)`. |
| 2 | Worker: local computation | Worker searches range and measures `compute_us`. |
| 3 | Worker → Hub: `TASK_RESULT (Task k, Attempt 1, FLAG_COMPUTE_TIME)` | Hub updates RTT estimate, stores result if first time. |
| 4 | Hub → Worker: `ACK_RESULT (Task k)` | Hub acknowledges accepted result. |
| 5 | Hub → Worker: `TASK_DISPATCH (Task m, Attempt 1)` | Hub dispatches next pending task (also serves as implicit ACK if step 4 was lost). |

### 2.3 Finite state machines

**Worker FSM:**

```text
JOINING    -- JOIN_ACK received                       --> WAIT_TASK
JOINING    -- TASK_DISPATCH received                  --> COMPUTING
JOINING    -- timeout / retry limit reached           --> FAILED
WAIT_TASK  -- TASK_DISPATCH (new task)                --> COMPUTING
WAIT_TASK  -- TASK_DISPATCH (same as last task)       --> WAIT_ACK (resend cached result)
WAIT_TASK  -- ACK_RESULT (NO_MORE_TASKS)              --> DONE
WAIT_TASK  -- idle_timeout expired                    --> FAILED
COMPUTING  -- result ready / send TASK_RESULT         --> WAIT_ACK
WAIT_ACK   -- ACK_RESULT (this Task_ID, no flag)      --> WAIT_TASK
WAIT_ACK   -- ACK_RESULT (NO_MORE_TASKS)              --> DONE
WAIT_ACK   -- TASK_DISPATCH (new Task_ID)             --> COMPUTING (implicit ACK)
WAIT_ACK   -- backoff timeout / resend TASK_RESULT    --> WAIT_ACK (or FAILED after max_retries)
```

**Hub Task FSM (Duplicate Suppression & Reassignment):**

| State | Event | Action | Next State |
|---|---|---|---|
| `PENDING` | Idle alive Worker available | Send `TASK_DISPATCH`, increment `Attempt_Num`, record `dispatch_time` | `DISPATCHED` |
| `DISPATCHED` | First valid `TASK_RESULT` for `Task_ID` | Store result once, update Worker RTT, free Worker, send `ACK_RESULT`, dispatch next | `DONE` |
| `DISPATCHED` | Worker `task_timeout` expires or Worker marked `DEAD` | Free Worker, put `Task_ID` back at front of queue, increment `reassigned_task_count` | `PENDING` |
| `DONE` | Any later/duplicate `TASK_RESULT` for `Task_ID` | Do not store or count again; increment `duplicate_results_dropped`; send `ACK_RESULT` (and resend current task if Worker missed it) | `DONE` |

**Hub Worker FSM:**
- `UNKNOWN → IDLE` on `WORKER_JOIN` (`JOIN_ACK` sent).
- `IDLE → BUSY` when a task is dispatched.
- `BUSY → IDLE` when its task result arrives or its task times out.
- `IDLE / BUSY → DEAD` when `now - last_seen > hb_timeout` (2.5 s) or after 3 consecutive task timeouts with no recent packet (`now - last_seen > hb_timeout / 2`). Any in-flight task is immediately requeued.
- `DEAD → IDLE` if a valid packet is later received from the same address (`touch()`).

### 2.4 Timers and parameters (Phase 2 values)

| Parameter | Default Value | Purpose |
|---|---|---|
| Worker ACK base timeout (`--timeout`) | `0.2 s` (200 ms) | Initial wait before retrying `TASK_RESULT`; backs off by `1.5^retry` up to `1.0 s`. |
| Worker max retries (`--max-retries`) | `15` | Max `TASK_RESULT` transmissions before giving up. |
| Worker heartbeat interval (`--heartbeat`) | `1.0 s` | Background liveness probe to Hub. |
| Worker idle timeout (`--idle-timeout`) | `15.0 s` | Stops Worker if Hub becomes permanently unreachable. |
| Hub initial task timeout (`--timeout`) | `0.5 s` | Initial reassignment timeout before first RTT sample for a Worker. |
| Hub minimum adaptive timeout (`--min-timeout`) | `0.2 s` (200 ms) | Lower bound on `SRTT + 4*RTTDEV + compute_est` (upper bound `5.0 s`). |
| Hub heartbeat timeout (`--hb-timeout`) | `2.5 s` | Marks silent Worker `DEAD` and requeues its in-flight task. |
| Hub timeout check interval | `0.05 s` (50 ms) | Polling cadence for `check_timeouts()`. |
| Hub fragment reassembly timeout | `5.0 s` | Discards incomplete fragment buffers. |
| Hub completion linger (`LINGER_SECONDS`) | `2.0 s` | Keeps Hub open after last task to answer late retries/heartbeats with `NO_MORE_TASKS`. |
| Hub idle timeout (`--idle-timeout`) | `30.0 s` | Aborts run if no packets arrive while tasks remain unfinished. |

---

## 3. Message Formats

### 3.1 Header
All multi-byte fields use big-endian (network byte order). The fixed header is **18 bytes** (`!HBBBHIBHI`):

| Field | Offset (bytes) | Size (bits) | Description |
|---|---:|---:|---|
| `Magic` | 0 | 16 | Constant `0x524A` (`"RJ"`). Rejects stray UDP packets cheaply. |
| `Version` | 2 | 8 | Protocol version (`1`). |
| `MsgType` | 3 | 8 | Message type (`0..5`, Section 3.2). |
| `Flags` | 4 | 8 | Bitfield (`0x01` = `NO_MORE_TASKS`, `0x02` = `FRAGMENT`, `0x04` = `COMPUTE_TIME`). |
| `Worker_ID` | 5 | 16 | Assigned by Hub (`0` during initial `WORKER_JOIN`). Supports up to 65,535 Workers. |
| `Task_ID` | 7 | 32 | Task identifier (`0` for non-task messages). No wrap-around for > 4 billion tasks. |
| `Attempt_Num` | 11 | 8 | `1` on initial dispatch, incremented on each reassignment (up to 255). |
| `Payload_Length` | 12 | 16 | Payload byte length (`0..512`). |
| `Payload_Checksum` | 14 | 32 | Unsigned CRC32 over header (with checksum field zeroed) + payload. |

Packing format:
```python
struct.pack('!HBBBHIBHI', 0x524A, version, msg_type, flags,
            worker_id, task_id, attempt_num, payload_length, checksum)
```

### 3.2 Message types and field use

| `MsgType` | Value | Direction | `Worker_ID` | `Task_ID` / `Attempt_Num` | Payload |
|---|---:|---|---|---|---|
| `WORKER_JOIN` | 0 | Worker → Hub | `0` | `0 / 0` | none (0 B) |
| `JOIN_ACK` | 1 | Hub → Worker | assigned ID | `0 / 0` | none (0 B) |
| `HEARTBEAT` | 2 | Worker → Hub | own ID | `0 / 0` | none (0 B) |
| `TASK_DISPATCH` | 3 | Hub → Worker | target Worker | `task_id / attempt` | 48 B |
| `TASK_RESULT` | 4 | Worker → Hub | own ID | copied from dispatch | 9 B (Phase 1) or 13 B (Phase 2) |
| `ACK_RESULT` | 5 | Hub → Worker | target Worker | copied from result (or `0/0` on broadcast shutdown) | none (0 B) |

### 3.3 Payload formats

| Message | Fields | Struct Format | Size |
|---|---|---|---:|
| `TASK_DISPATCH` | `Range_Start` (`uint64`), `Range_End` (`uint64`, exclusive), `Target_Digest` (`32s`, SHA-256) | `!QQ32s` | 48 bytes |
| `TASK_RESULT` (basic) | `Found` (`uint8`: 0 or 1), `Value` (`uint64`) | `!BQ` | 9 bytes |
| `TASK_RESULT` (`FLAG_COMPUTE_TIME`) | `Found` (`uint8`), `Value` (`uint64`), `Compute_us` (`uint32`, microseconds) | `!BQI` | 13 bytes |

### 3.4 Flags

| Bit | Mask | Name | Meaning |
|---:|---:|---|---|
| 0 | `0x01` | `NO_MORE_TASKS` | All tasks are finished (`all_done = True`); Worker should exit cleanly. |
| 1 | `0x02` | `FRAGMENT` | Datagram payload starts with the 2-byte fragment header (`Frag_Index`, `Frag_Count`). |
| 2 | `0x04` | `COMPUTE_TIME` | `TASK_RESULT` payload includes trailing 4-byte `Compute_us` field (`!BQI`). |
| 3–7 | — | Reserved | Set to `0`, ignored on receipt. |

### 3.5 Checksum and validation
The sender zeros `Payload_Checksum`, computes `zlib.crc32(header + payload) & 0xFFFFFFFF`, and inserts it at bytes 14–17. Covering the header protects `Worker_ID`, `Task_ID`, `Attempt_Num`, `Flags`, and `Payload_Length` against corruption. On receipt, the receiver silently drops any packet failing checks in this order:
1. `len(data) >= 18`
2. `Magic == 0x524A`
3. `Version == 1`
4. `MsgType in {0..5}`
5. `len(payload) == Payload_Length <= 512`
6. Recomputed CRC32 matches `Payload_Checksum`

The Hub additionally ignores any `TASK_RESULT` or `HEARTBEAT` whose `(Worker_ID, source IP:port)` does not match a registered Worker, or whose `Task_ID` is unknown.

### 3.6 Fragmentation rule
If an application payload exceeds `MAX_PAYLOAD` (512 bytes), `pack_packets()` sets `FLAG_FRAGMENT` (`0x02`) and splits the payload into pieces of at most **510 bytes** (leaving 2 bytes for the fragment header so total payload stays ≤ 512 bytes):
- Byte 0 of fragment payload: `Frag_Index` (`uint8`, `0 .. Frag_Count - 1`)
- Byte 1 of fragment payload: `Frag_Count` (`uint8`, `1 .. 255`)
- Bytes `2..N`: fragment data slice

Each fragment carries its own 18-byte RMSH header and independent CRC32 checksum. The receiver's `Reassembler` groups fragments by `(MsgType, Worker_ID, Task_ID, Attempt_Num)`, accepts out-of-order arrival, ignores duplicate `Frag_Index` values, and expires incomplete fragment sets after `5.0 s`. Once all `Frag_Count` fragments arrive, the original payload is reassembled with `FLAG_FRAGMENT` cleared and delivered to normal protocol processing.

### 3.7 Sample messages
Real hex dumps produced by our Phase 2 implementation (`Worker_ID = 1`, `Task_ID = 1`, `Attempt_Num = 1`):

```text
field order: Magic | Ver | Type | Flags | Worker_ID | Task_ID     | Att | Len   | Checksum

WORKER_JOIN       52 4a | 01 | 00 | 00 | 00 00 | 00 00 00 00 | 00 | 00 00 | 37 e3 a3 8a
JOIN_ACK          52 4a | 01 | 01 | 00 | 00 01 | 00 00 00 00 | 00 | 00 00 | 15 bd 34 0d
HEARTBEAT         52 4a | 01 | 02 | 00 | 00 01 | 00 00 00 00 | 00 | 00 00 | 04 c0 5e 74
TASK_DISPATCH     52 4a | 01 | 03 | 00 | 00 01 | 00 00 00 01 | 01 | 00 30 | 40 2f 05 5c
  payload (48B):  start=0, end=2000, digest=SHA-256(275)

TASK_RESULT (P2)  52 4a | 01 | 04 | 04 | 00 01 | 00 00 00 01 | 01 | 00 0d | fa 18 c3 d9
  payload (13B):  01 (found=1) | 00 00 00 00 00 00 01 13 (value=275) | 00 00 03 52 (850 us)

ACK_RESULT        52 4a | 01 | 05 | 00 | 00 01 | 00 00 00 01 | 01 | 00 00 | f5 1c 5a 44

FRAGMENT 0/2      52 4a | 01 | 03 | 02 | 00 01 | 00 00 00 01 | 01 | 02 00 | e8 23 b3 5b
  frag hdr+data:  00 02 | 41 41 41 41 ... (510 bytes data; total datagram = 530 bytes)
FRAGMENT 1/2      52 4a | 01 | 03 | 02 | 00 01 | 00 00 00 01 | 01 | 00 5c | f9 43 74 dd
  frag hdr+data:  01 02 | 41 41 41 41 ... (90 bytes data; total datagram = 110 bytes)
```

---

## 4. Communication Procedures

### 4.1 Session start
1. Hub binds its UDP socket, builds `num_tasks` deterministic tasks using `--seed`, and enters its receive/timeout loop.
2. Each Worker sends `WORKER_JOIN` (`Worker_ID=0`) every `timeout` seconds (up to `5 * max_retries` tries) until it receives `JOIN_ACK` or an early `TASK_DISPATCH`.
3. On `WORKER_JOIN`, the Hub registers `(ip, port)` and assigns the next `Worker_ID`. If the same `(ip, port)` joins again (because `JOIN_ACK` was lost), the Hub returns the existing `Worker_ID` and resends its current task (if any) without creating a duplicate Worker entry.
4. Immediately after `JOIN_ACK`, the Hub dispatches a pending task via `dispatch_idle()`.

### 4.2 Normal data exchange
1. Hub pops `task_id` from `TaskQueue.pending`, increments `Attempt_Num`, sends `TASK_DISPATCH`, and records `worker.current_task`, `worker.current_attempt`, and `worker.dispatch_time`.
2. Worker computes the SHA-256 search while timing execution with `time.perf_counter()`, packs `(found, value, compute_us)`, and sends `TASK_RESULT` with `FLAG_COMPUTE_TIME`.
3. Hub validates the packet, updates the Worker's RTT estimate (if `attempt` matches `current_attempt`), inserts the result into `results` / `results.csv`, clears `worker.current_task`, sends `ACK_RESULT`, and dispatches the next pending task.
4. Worker accepts either `ACK_RESULT` (for the current `Task_ID`) or the next `TASK_DISPATCH` (Dispatch-as-ACK) as completion of the current task and continues.

### 4.3 Error recovery
- **Lost `TASK_DISPATCH`:** Worker stays in `WAIT_TASK` while the Hub's timer for `worker.current_task` expires (`now - dispatch_time > task_timeout`). Hub frees the Worker, calls `TaskQueue.requeue(task_id)`, increments `reassigned_task_count`, and dispatches the task (`Attempt_Num + 1`) to an idle Worker (avoiding the Worker that timed out when another idle Worker is available).
- **Lost `TASK_RESULT`:** Worker receives no ACK within its retry window and retransmits `TASK_RESULT` with exponential backoff (`min(timeout * 1.5^retry, 1.0)`). If the Hub's reassignment timer fires first, another Worker may also run the task; whichever result arrives first is stored, and the second is acknowledged and counted in `duplicate_results_dropped`.
- **Lost `ACK_RESULT`:**
  - If the next `TASK_DISPATCH` arrives, the Worker treats it as an implicit ACK (zero retries needed).
  - If no next task arrived (or both `ACK_RESULT` and the next `TASK_DISPATCH` were lost), the Worker retransmits `TASK_RESULT`. The Hub sees the task is already `DONE`, increments `duplicate_results_dropped`, resends `ACK_RESULT`, and—if the Worker already has a newer `current_task` assigned—resends that `TASK_DISPATCH` immediately.
- **Worker crash:**
  - Within `task_timeout` (~200–500 ms), the crashed Worker's in-flight task times out, gets requeued with `Attempt_Num + 1`, and is dispatched to a surviving idle Worker.
  - Once `now - last_seen > hb_timeout` (2.5 s) or after 3 consecutive task timeouts with no heartbeat, the Hub marks the Worker `DEAD` so no further tasks are assigned to it.
- **Corrupted packets:** Dropped on CRC32 mismatch and recovered identically to lost packets.

### 4.4 Fragmentation & reassembly procedure
Both Hub and Worker send through `pack_packets()` and receive through `Reassembler.feed()`. Small payloads (≤ 512 bytes) travel as a single unfragmented datagram (`FLAG_FRAGMENT = 0`). Payloads > 512 bytes are split into ≤ 510-byte fragments with `FLAG_FRAGMENT = 1`. If any fragment is lost, the incomplete entry expires after 5.0 s and higher-level retransmission/reassignment recovers the message.

### 4.5 Clean shutdown
1. `FLAG_NO_MORE_TASKS` is **never** sent merely because `pending` is empty—tasks may still be in-flight on other Workers (and could still need reassignment if a Worker crashes).
2. Workers that finish while other tasks remain in-flight receive `ACK_RESULT (flags=0)` and stay idle in `WAIT_TASK`.
3. When the last uncompleted task is accepted (`all_done = True`), the Hub sends `ACK_RESULT (FLAG_NO_MORE_TASKS)` to the finishing Worker and broadcasts `ACK_RESULT (Task_ID=0, FLAG_NO_MORE_TASKS)` to all other alive Workers.
4. The Hub lingers for `LINGER_SECONDS = 2.0 s` after `all_done`. Any late `TASK_RESULT` or `HEARTBEAT` arriving during linger receives `ACK_RESULT (FLAG_NO_MORE_TASKS)` so every surviving Worker exits cleanly even under 10% packet loss.

---

## 5. Reliability & Performance Features

### 5.1 Retransmission strategy (Worker)
When waiting for `ACK_RESULT` on a `TASK_RESULT`, the Worker retries up to `max_retries = 15` times using capped exponential backoff:
```text
wait(retry) = min(base_timeout * (1.5 ** retry), 1.0 s)    # retry = 0, 1, ..., 14
```
Starting at `0.2 s`, backoff grows smoothly (`0.20, 0.30, 0.45, 0.68, 1.00 s, ...`), avoiding packet floods under `delay 150ms` while recovering quickly from single drops under `loss 10%`. If a Worker receives a duplicate `TASK_DISPATCH` for the task it just completed, it immediately resends its cached result instead of recomputing.

### 5.2 Compute-aware adaptive timeout (Hub)
When a `TASK_RESULT` with `FLAG_COMPUTE_TIME` arrives for a Worker's current task and current attempt, the Hub calculates a network-only RTT sample:
```text
total_s = now - worker.dispatch_time
net_rtt = max(0.001, total_s - compute_us / 1_000_000)
```
Using RFC 6298 EWMA weights (`alpha = 1/8 = 0.125`, `beta = 1/4 = 0.25`):
- **First sample:**
  - `SRTT = net_rtt`
  - `RTTDEV = net_rtt / 2`
  - `compute_est = compute_s`
- **Subsequent samples:**
  - `RTTDEV = 0.75 * RTTDEV + 0.25 * |SRTT - net_rtt|`
  - `SRTT = 0.875 * SRTT + 0.125 * net_rtt`
  - `compute_est = 0.75 * compute_est + 0.25 * compute_s`
- **Per-Worker reassignment timeout:**
  ```text
  RTO = clamp(SRTT + 4 * RTTDEV + compute_est, min_timeout, max_timeout)
  ```
  with defaults `base_timeout = 0.5 s` (before first sample), `min_timeout = 0.2 s`, and `max_timeout = 5.0 s`.

On a fast LAN, `RTO` settles to `0.2 s`, enabling rapid failover when a Worker crashes or a dispatch is dropped. Under `delay 150ms`, `SRTT` adapts above `0.15 s` so `RTO` rises naturally (~0.25–0.35 s), preventing false reassignments.

### 5.3 Heartbeat & crash detection
Workers send `HEARTBEAT` every `1.0 s` in a daemon thread. Every valid packet from a Worker (`WORKER_JOIN`, `HEARTBEAT`, `TASK_RESULT`) refreshes `worker.last_seen`, sets `worker.alive = True`, and resets `worker.timeouts = 0`. Every `50 ms`, the Hub checks `check_timeouts()` to detect expired tasks and silent Workers (`now - last_seen > 2.5 s`).

### 5.4 Duplicate suppression
Exactly-once semantics are enforced by `TaskQueue.done` (a set of accepted `Task_ID`s). `mark_done(task_id)` returns `True` only on the first arrival (and also removes `task_id` from `pending` if it had been requeued). Every subsequent `TASK_RESULT` for the same `Task_ID`—whether from a retransmission by the same Worker or a late reply after reassignment to another Worker—is acknowledged (`ACK_RESULT`), counted in `duplicate_results_dropped`, and never written to `results.csv` again.

### 5.5 Dispatch-as-ACK & fragmentation efficiency
- **Dispatch-as-ACK** eliminates an extra round-trip penalty whenever `ACK_RESULT` is lost but the next `TASK_DISPATCH` arrives.
- **Fragmentation** keeps every UDP datagram ≤ 530 bytes (18 B header + 512 B max payload), avoiding IP-layer fragmentation while supporting larger payloads when needed.

---

## 6. Experimental Evaluation Plan

### 6.1 Testbed & reproducibility
- **Topology:** 1 Command Hub (`localhost:12000`) + 4 concurrent Workers processing `1,000` hash-search tasks (`range = 2000`).
- **Deterministic seeds:** Each scenario is repeated **5 times** using seeds `1, 2, 3, 4, 5` (`--seed-start 1 --runs 5`).
- **Environment:** Python 3 (standard library only), cross-platform across Windows 10/11 and Linux.

### 6.2 Test scenarios and acceptance criteria

| Scenario | Impairment | Acceptance Criteria |
|---|---|---|
| **Baseline (LAN)** | None | All 1,000 tasks completed correctly; zero duplicate executions (`executions == 1000`). |
| **Worker Crash** | Hard-kill (`kill()`) Worker 1 mid-run (~10% progress) | Hub detects timeout/crash, reassigns pending tasks to Workers 2/3/4; 100% of tasks complete with 0 wrong/duplicate results. |
| **Severe Loss** | `10%` packet loss | Duplicate suppression triggers (`duplicate_results_dropped >= 0`, zero duplicate rows in `results.csv`); 100% of tasks complete. |
| **Delayed ACKs** | `150 ms` delay on Server outbound | Workers handle delayed ACKs without crashing or infinite retransmissions; 100% of tasks complete. |

### 6.3 Metrics collected
Every run records packet logs (`server.csv`, `worker_1..4.csv`), accepted results (`results.csv`), server metrics (`server_metrics.csv`), and per-worker stats (`stats_worker_1..4.csv`):

| Metric | Definition & Measurement Method |
|---|---|
| `total_completion_time_ms` | `(completion_time - first_dispatch_time) * 1000` measured at the Hub (`server_metrics.csv`). |
| `reassigned_task_count` | Count of in-flight tasks requeued by the Hub due to task timeout or Worker crash (`server_metrics.csv`). |
| `duplicate_results_dropped` | Count of duplicate `TASK_RESULT` packets ignored after `Task_ID` is already in `done` (`server_metrics.csv`). |
| `worker_idle_time_ms` | Mean across surviving Workers of `(total_elapsed_s - total_compute_s) * 1000` (`stats_worker_N.csv`). |

### 6.4 Impairment commands (Linux `netem` & Windows Clumsy)

**Linux (`tc` / `netem` — automated via `scripts/netem_setup.sh`):**
```bash
# Severe Loss (10%)
sudo tc qdisc add dev lo root netem loss 10%

# Delayed ACKs (150 ms on server outbound UDP port 12000)
sudo tc qdisc add dev lo root handle 1: prio
sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay 150ms
sudo tc filter add dev lo protocol ip parent 1:0 prio 3 u32 \
    match ip protocol 17 0xff match ip sport 12000 0xffff flowid 1:3

# Cleanup (always run after each test)
sudo tc qdisc del dev lo root
```

**Windows (Clumsy + Wireshark — guided via `tests/run_experiments.py --pause`):**
- `severe_loss`: Clumsy filter `udp and (udp.DstPort == 12000 or udp.SrcPort == 12000)`, Drop `10.0%` (Inbound & Outbound).
- `delayed_acks`: Clumsy filter `udp and udp.SrcPort == 12000`, Lag `150 ms` (Outbound).
- Packet capture: Wireshark on Npcap loopback adapter with capture filter `udp port 12000`; save 2 runs per scenario (8 `.pcap` files in `captures/`).

### 6.5 Automation & aggregation
- **Windows:** `python tests/run_experiments.py --scenario <name> --runs 5 --pause`
- **Linux:** `sudo ./scripts/run_experiments.sh lo 12000`
- Raw per-run outputs are saved in `results/<scenario>/run_<k>_seed_<seed>/` and `results/<scenario>/runs.csv`.
- Aggregated **min / median / max** statistics across all 5 runs are written to `results/summary.csv`.

---

## 7. Example Use Case Walkthrough

### 7.1 End-to-end session trace (from `logs/server.csv`, seed 1)
Below is an excerpt from an actual Phase 2 baseline run (1 Hub + 4 Workers, 1,000 tasks, completed in `0.548 s`):

```text
# 1. Worker 1 joins and receives Task 1 (48 B payload)
1797171533.747363  RECV  WORKER_JOIN    task=0     worker=0  att=0  len=0   127.0.0.1:62419
1797171533.747592  SEND  JOIN_ACK       task=0     worker=1  att=0  len=0   127.0.0.1:62419
1797171533.747713  SEND  TASK_DISPATCH  task=1     worker=1  att=1  len=48  127.0.0.1:62419

# 2. Worker 1 returns timed TASK_RESULT (13 B payload) ~2.48 ms later; Hub ACKs & dispatches Task 2
1797171533.750196  RECV  TASK_RESULT    task=1     worker=1  att=1  len=13  127.0.0.1:62419
1797171533.750905  SEND  ACK_RESULT     task=1     worker=1  att=1  len=0   127.0.0.1:62419
1797171533.751016  SEND  TASK_DISPATCH  task=2     worker=1  att=1  len=48  127.0.0.1:62419
...
# 3. End of queue: Workers 4, 3, and 1 finish tasks 999, 997, 998 while Task 1000 is still
#    in-flight on Worker 2. They receive ACK_RESULT (flags=0) and wait idle.
1797171534.294061  RECV  TASK_RESULT    task=999   worker=4  att=1  len=13  127.0.0.1:62422
1797171534.294141  SEND  ACK_RESULT     task=999   worker=4  att=1  len=0   127.0.0.1:62422
1797171534.294579  RECV  TASK_RESULT    task=997   worker=3  att=1  len=13  127.0.0.1:62421
1797171534.294638  SEND  ACK_RESULT     task=997   worker=3  att=1  len=0   127.0.0.1:62421
1797171534.294766  RECV  TASK_RESULT    task=998   worker=1  att=1  len=13  127.0.0.1:62419
1797171534.294838  SEND  ACK_RESULT     task=998   worker=1  att=1  len=0   127.0.0.1:62419

# 4. Worker 2 finishes Task 1000 -> all_done becomes True -> Hub sends NO_MORE_TASKS to Worker 2
#    and broadcasts ACK_RESULT (task=0, NO_MORE_TASKS) to idle Workers 1, 3, and 4.
1797171534.295705  RECV  TASK_RESULT    task=1000  worker=2  att=1  len=13  127.0.0.1:62420
1797171534.295758  SEND  ACK_RESULT     task=1000  worker=2  att=1  len=0   127.0.0.1:62420  [NO_MORE_TASKS]
1797171534.295791  SEND  ACK_RESULT     task=0     worker=1  att=0  len=0   127.0.0.1:62419  [NO_MORE_TASKS]
1797171534.295831  SEND  ACK_RESULT     task=0     worker=3  att=0  len=0   127.0.0.1:62421  [NO_MORE_TASKS]
1797171534.295868  SEND  ACK_RESULT     task=0     worker=4  att=0  len=0   127.0.0.1:62422  [NO_MORE_TASKS]
```

### 7.2 Loss & crash recovery walkthrough
When **Worker 1 is hard-killed** while computing a task (e.g., `Task 104`, `Attempt 1`):
1. Hub's `check_timeouts()` fires after Worker 1's adaptive timeout (`~200 ms`), clears Worker 1's assignment, increments `reassigned_task_count`, and requeues `Task 104`.
2. `dispatch_idle()` assigns `Task 104` with `Attempt_Num = 2` to an idle surviving Worker (e.g., Worker 2).
3. Worker 2 computes `Task 104`, returns `TASK_RESULT (Task 104, Attempt 2)`, and receives `ACK_RESULT`.
4. After `hb_timeout` (`2.5 s`) or 3 consecutive timeouts without a heartbeat, Worker 1 is marked `DEAD` and receives no further tasks.

When **10% packet loss** drops an `ACK_RESULT` (and no subsequent `TASK_DISPATCH` reaches the Worker):
1. Worker waits `200 ms` and retransmits `TASK_RESULT` with the same `Task_ID` and `Attempt_Num`.
2. Hub observes `Task_ID` is already in `TaskQueue.done`, increments `duplicate_results_dropped`, does **not** write a duplicate row to `results.csv`, and sends `ACK_RESULT` again so the Worker proceeds.

### 7.3 Packet capture (PCAP) excerpt
In Wireshark (filter: `udp.port == 12000`), every RMSH packet appears as a UDP datagram whose payload starts with `52 4a` (`RJ`). For example, a `TASK_RESULT` with `FLAG_COMPUTE_TIME` (`0x04`) and its `ACK_RESULT` appear on the wire as:

```text
Frame A (Worker -> Hub, UDP len 39 = 8 UDP + 18 RMSH hdr + 13 payload):
  52 4a 01 04 04 00 01 00 00 00 01 01 00 0d fa 18 c3 d9
  01 00 00 00 00 00 00 01 13 00 00 03 52
  Decoded: Magic=0x524A, Ver=1, Type=TASK_RESULT(4), Flags=COMPUTE_TIME(0x04),
           Worker_ID=1, Task_ID=1, Attempt=1, Len=13, CRC32=0xfa18c3d9,
           Found=1, Value=275, Compute=850 us

Frame B (Hub -> Worker, UDP len 26 = 8 UDP + 18 RMSH hdr + 0 payload):
  52 4a 01 05 00 00 01 00 00 00 01 01 00 00 f5 1c 5a 44
  Decoded: Magic=0x524A, Ver=1, Type=ACK_RESULT(5), Flags=0x00,
           Worker_ID=1, Task_ID=1, Attempt=1, Len=0, CRC32=0xf51c5a44
```

> **[TODO before LMS submission]:** After capturing `captures/severe_loss_run1.pcap` and `captures/worker_crash_run1.pcap` in Wireshark, paste a short Wireshark packet-list excerpt (or screenshot) here showing a retransmitted `TASK_RESULT` (`duplicate_results_dropped`) or reassigned `TASK_DISPATCH` (`Attempt_Num = 2`).
