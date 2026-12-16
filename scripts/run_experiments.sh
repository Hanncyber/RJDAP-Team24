#!/usr/bin/env bash
# Runs all 4 RJDAP scenarios (5 runs each) on Linux with tc/netem and optional tcpdump captures.
# Usage: sudo ./scripts/run_experiments.sh [iface] [port]

set -e

IFACE="${1:-lo}"
PORT="${2:-12000}"
RUNS=5

cleanup() {
    ./scripts/netem_setup.sh clear "$IFACE"
}
trap cleanup EXIT

mkdir -p captures results

for SCENARIO in baseline worker_crash severe_loss delayed_acks; do
    ./scripts/netem_setup.sh "$SCENARIO" "$IFACE" "$PORT"

    # capture first 2 runs with tcpdump if installed
    for R in 1 2; do
        if command -v tcpdump >/dev/null 2>&1; then
            tcpdump -i "$IFACE" -w "captures/${SCENARIO}_run${R}.pcap" "udp port ${PORT}" >/dev/null 2>&1 &
            TCPDUMP_PID=$!
            sleep 0.3
            python3 tests/run_experiments.py --scenario "$SCENARIO" --runs 1 --seed-start "$R" --port "$PORT"
            kill "$TCPDUMP_PID" 2>/dev/null || true
            wait "$TCPDUMP_PID" 2>/dev/null || true
        fi
    done

    # run full 5 repetitions for clean min/median/max CSVs
    python3 tests/run_experiments.py --scenario "$SCENARIO" --runs "$RUNS" --seed-start 1 --port "$PORT"
    ./scripts/netem_setup.sh clear "$IFACE"
done

echo "Done. Check results/summary.csv and captures/"
