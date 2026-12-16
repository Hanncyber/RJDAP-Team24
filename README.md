# RMSH
## Reliable Job Dispatch & Aggregation Protocol over UDP

**Computer Networks Major Task — Fall 2026**  
**Project 2 (RJDAP) | Phase 2: Feature Completion & Tests**

### Team Members

| Name | Student ID |
|---|---|
| Hana Tamer Ismaeil | 24P0336 |
| Raghad Mohamed ElSherif | 24P0044 |
| Salma Mohamed ElSherif | 24P0012 |
| Mohamed Kareem Kamal | 24P0047 |

### Demo Video
**Phase 1 Video link:** https://drive.google.com/file/d/1SuUitVlP0ghvRC18MpxdOu7pvuG7o15W/view?usp=sharing

---

## 1. Project Overview

RMSH is a custom application-layer protocol over UDP for reliable job dispatch and result aggregation.

A central **Command Hub (server)** distributes stateless SHA-256 hash-search tasks to a pool of **Worker clients**. Each Worker computes its task and returns the result to the Hub.

Phase 2 implements all mandatory RJDAP features:

- **Initialization & Data Exchange:** `WORKER_JOIN`, `JOIN_ACK`, `HEARTBEAT`, `TASK_DISPATCH`, `TASK_RESULT`, and `ACK_RESULT`
- **Exactly-Once Result Delivery:** Duplicate suppression keyed by `Task_ID` across retries and reassignments
- **Timeout-Based Task Reassignment:** In-flight tasks are requeued with `Attempt_Num + 1` and dispatched to another alive Worker on timeout
- **Worker Crash Detection:** Missed heartbeats (or repeated task timeouts) mark a Worker dead and immediately reassign its task
- **Compute-Aware Adaptive Timeout:** Workers report compute time in `TASK_RESULT` (`FLAG_COMPUTE_TIME`); the Hub maintains per-Worker `SRTT` and `RTTDEV` to adapt the reassignment timeout
- **Payload Fragmentation & Reassembly:** Payloads larger than 512 bytes are split using `FLAG_FRAGMENT` and a 2-byte fragment header (`Frag_Index`, `Frag_Count`), reassembled at the receiver, and expired on timeout
- **Metrics & Logging:** Per-packet CSV logs plus `total_completion_time_ms`, `reassigned_task_count`, `duplicate_results_dropped`, and `worker_idle_time_ms`

## 2. Requirements

- **Python:** 3.8 or newer (Python standard library only; no external packages required)
- **Windows testing:** [Wireshark](https://www.wireshark.org/) (with Npcap) for `.pcap` captures and [Clumsy](https://jagt.github.io/clumsy/) for loss/delay injection
- **Linux testing:** `tc` (`iproute2` / `netem`) and `tcpdump`

## 3. Project Structure

```text
protocol/   Header encoding, fragmentation/reassembly, message types, CRC32, CSV logger
server/     Command Hub, task queue, worker registry, adaptive timeout & reassignment
worker/     Worker client, hash-search computation, idle-time tracking
tests/      Protocol tests, baseline script, result verifier, 4-scenario experiment runner
scripts/    Linux tc/netem setup and automated experiment runner
logs/       Single-run CSV logs (baseline / manual runs)
results/    5-run experiment logs, per-scenario runs.csv, and min/median/max summary.csv
captures/   Wireshark / tcpdump packet captures (.pcap)
docs/       Project proposal and Mini-RFC
```

## 4. Quick Start & Unit Tests

Run all commands from the **project root directory**.

```bash
python -m tests.test_protocol
python tests/baseline.py
```

`tests/test_protocol.py` verifies header packing/unpacking, CRC32 corruption detection, timed results (`FLAG_COMPUTE_TIME`), and payload fragmentation/reassembly (out-of-order, duplicate fragments, and timeout expiry).

`tests/baseline.py` starts 1 server and 4 workers on localhost for 1,000 tasks and verifies zero duplicate executions and 100% correct results.

## 5. Running All 4 Test Scenarios (Windows + Wireshark + Clumsy)

Use `tests/run_experiments.py` with `--pause` so it prompts you between scenarios and before runs 1–2 (for saving Wireshark `.pcap` files):

```powershell
python tests/run_experiments.py --scenario baseline --runs 5 --pause
python tests/run_experiments.py --scenario worker_crash --runs 5 --pause
python tests/run_experiments.py --scenario severe_loss --runs 5 --pause
python tests/run_experiments.py --scenario delayed_acks --runs 5 --pause
```

### Clumsy Settings (Windows)

| Scenario | Clumsy Setting |
|---|---|
| `baseline` | OFF |
| `worker_crash` | OFF (Worker 1 is hard-killed automatically mid-run) |
| `severe_loss` | Filter: `udp and (udp.DstPort == 12000 or udp.SrcPort == 12000)` → **Drop** `10.0%` (Inbound & Outbound) |
| `delayed_acks` | Filter: `udp and udp.SrcPort == 12000` → **Lag** `150 ms` (Outbound) |

### Wireshark Capture Steps (Windows)

1. Open Wireshark and select **Adapter for loopback traffic capture** (Npcap).
2. Set capture filter: `udp port 12000`.
3. Capture at least **2 runs per scenario** (8 `.pcap` files total) and save them in `captures/`:
   - `captures/baseline_run1.pcap`, `captures/baseline_run2.pcap`
   - `captures/worker_crash_run1.pcap`, `captures/worker_crash_run2.pcap`
   - `captures/severe_loss_run1.pcap`, `captures/severe_loss_run2.pcap`
   - `captures/delayed_acks_run1.pcap`, `captures/delayed_acks_run2.pcap`

RMSH packets start with the magic bytes `52 4a` (`RJ`). Refer to `docs/mini_rfc.md` for the exact header layout.

## 6. Running on Linux (`tc` / `netem`)

Exact `netem` commands (replace `lo` with your network interface if running across hosts):

- **Severe Loss (`loss 10%`):**
  ```bash
  sudo tc qdisc add dev lo root netem loss 10%
  ```
- **Delayed ACKs (`delay 150ms` on server outbound UDP port 12000):**
  ```bash
  sudo tc qdisc add dev lo root handle 1: prio
  sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay 150ms
  sudo tc filter add dev lo protocol ip parent 1:0 prio 3 u32 \
      match ip protocol 17 0xff match ip sport 12000 0xffff flowid 1:3
  ```
- **Remove all `netem` rules:**
  ```bash
  sudo tc qdisc del dev lo root
  ```

Helper scripts are included in `scripts/`:

```bash
# apply or clear a single profile manually
sudo ./scripts/netem_setup.sh severe_loss lo
sudo ./scripts/netem_setup.sh delayed_acks lo 12000
sudo ./scripts/netem_setup.sh clear lo

# run all 4 scenarios (5 runs each + tcpdump captures for runs 1-2)
sudo ./scripts/run_experiments.sh lo 12000
```

## 7. Running Server and Workers Manually

**Terminal 1 — Command Hub**

```bash
python -m server.server --port 12000 --tasks 1000 --seed 1 --metrics logs/server_metrics.csv
```

**Terminals 2–5 — Workers 1 to 4**

```bash
python -m worker.client --server localhost --port 12000 --log logs/worker_1.csv --stats logs/stats_worker_1.csv
```

Verify results after a manual run:

```bash
python -m tests.test_results --logs logs --tasks 1000
# add --allow-reassigned for worker_crash / severe_loss / delayed_acks
```

## 8. Logs and Measurement Outputs

- **Packet logs (`server.csv`, `worker_N.csv`):**
  `timestamp,direction,msg_type,task_id,worker_id,attempt,payload_len,peer`
- **Accepted task results (`results.csv`):**
  `task_id,worker_id,attempt,found,value,correct`
- **Server metrics (`server_metrics.csv`):**
  `total_completion_time_ms,reassigned_task_count,duplicate_results_dropped,tasks_completed,wrong_results,malformed_packets,workers_joined`
- **Worker stats (`stats_worker_N.csv`):**
  `worker_id,tasks_done,compute_time_ms,idle_time_ms,total_time_ms`
- **Experiment outputs (`results/`):**
  - `results/<scenario>/runs.csv` — raw values for all 5 runs (`seed` 1..5)
  - `results/summary.csv` — aggregated `min`, `median`, and `max` per metric per scenario
