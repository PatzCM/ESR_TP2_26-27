#!/bin/sh
# core_frr_ospf_fix.sh - turn OSPF on in a running CORE session when the
# machine has FRR instead of Quagga.
#
# SYMPTOM: ott.py says "[Errno 101] Network is unreachable", and `ip route`
#          on a router only lists its own directly connected networks.
# CAUSE:   the scenarios use CORE's Quagga services (zebra, OSPFv2). They
#          write the OSPF settings to /usr/local/etc/quagga/Quagga.conf, but
#          FRR reads /etc/frr/frr.conf, so the routers start with OSPF off.
# FIX:     load the Quagga.conf that CORE generated into each router's FRR.
#
# Run on the host (not inside a node), after pressing Start in CORE:
#     sh tools/core_frr_ospf_fix.sh
# Machines that really run Quagga don't need this.

SESSION=$(ls -dt /tmp/pycore.* 2>/dev/null | head -1)
[ -n "$SESSION" ] || { echo "No running CORE session (/tmp/pycore.*)"; exit 1; }
echo "CORE session: $SESSION"

for ctl in "$SESSION"/*; do
    [ -S "$ctl" ] || continue                       # node control sockets only
    name=$(basename "$ctl")
    if vcmd -c "$ctl" -- test -f /usr/local/etc/quagga/Quagga.conf 2>/dev/null; then
        # IPv6 (ospf6) lines use old Quagga syntax and fail; IPv4 OSPF is what we need
        vcmd -c "$ctl" -- vtysh -f /usr/local/etc/quagga/Quagga.conf >/dev/null 2>&1
        echo "  $name: OSPF settings loaded"
    fi
done

echo "Waiting for routes (up to 30 s)..."
for ctl in "$SESSION"/*; do
    [ -S "$ctl" ] || continue
    vcmd -c "$ctl" -- test -f /usr/local/etc/quagga/Quagga.conf 2>/dev/null || continue
    i=0
    while [ $i -lt 30 ] && ! vcmd -c "$ctl" -- ip route | grep -q "proto ospf"; do
        sleep 1; i=$((i + 1))
    done
    printf "  %s: %s OSPF routes\n" "$(basename "$ctl")" \
        "$(vcmd -c "$ctl" -- ip route | grep -c 'proto ospf')"
done
