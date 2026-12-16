#!/usr/bin/env bash
# Helper to apply or clear Linux tc/netem rules for RJDAP scenarios.
# Usage:
#   sudo ./scripts/netem_setup.sh clear [iface]
#   sudo ./scripts/netem_setup.sh severe_loss [iface]
#   sudo ./scripts/netem_setup.sh delayed_acks [iface] [port]

set -e

MODE="${1:-clear}"
IFACE="${2:-lo}"
PORT="${3:-12000}"

clear_qdisc() {
    tc qdisc del dev "$IFACE" root 2>/dev/null || true
}

case "$MODE" in
    clear|baseline|worker_crash)
        clear_qdisc
        echo "Cleared netem on $IFACE"
        ;;
    severe_loss)
        clear_qdisc
        tc qdisc add dev "$IFACE" root netem loss 10%
        echo "Applied 10% loss on $IFACE"
        ;;
    delayed_acks)
        clear_qdisc
        # delay only packets sent from the server UDP port (outbound)
        tc qdisc add dev "$IFACE" root handle 1: prio
        tc qdisc add dev "$IFACE" parent 1:3 handle 30: netem delay 150ms
        tc filter add dev "$IFACE" protocol ip parent 1:0 prio 3 u32 \
            match ip protocol 17 0xff \
            match ip sport "$PORT" 0xffff flowid 1:3
        echo "Applied 150ms delay on $IFACE for UDP sport $PORT"
        ;;
    *)
        echo "Unknown mode: $MODE"
        exit 1
        ;;
esac
