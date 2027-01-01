#!/usr/bin/env bash
# vm-exec.sh N CMD...: CMD as root on VM N of a running bridge-network lane,
# vm-exec.sh monitor N COMMAND: a command to its QEMU monitor,
# vm-exec.sh replace N: VM N powered off and booted with a blank data disk,
# vm-exec.sh cut N / rejoin N: VM N cut off from the other VMs on the host's
# bridge, and back; the host goes on reaching it,
# vm-exec.sh same-boot N: fails if VM N rebooted since it was last booted,
# for tests that inject faults. WORKDIR and DISK are the lane's.
set -euo pipefail
: "${WORKDIR:?}"
# shellcheck source=vm.sh
. "$(cd "$(dirname "$0")" && pwd)/vm.sh"
VM_NET=bridge
if [ "${1:-}" = monitor ]; then
    shift
    vm_monitor "$@"
elif [ "${1:-}" = replace ]; then
    : "${DISK:?}"
    vm_same_boot "$2"
    size=$(stat -c %s "$WORKDIR/data$2.raw")
    vm_power_cut "$2"
    rm -f "$WORKDIR/data$2.raw"
    truncate -s "$size" "$WORKDIR/data$2.raw"
    vm_start "$2" "${WORKER_MEM:-5120}"
    vm_ssh_up "$2"
elif [ "${1:-}" = cut ]; then
    sudo ebtables -A FORWARD -i "rdrbd-tap$2" -j DROP
    sudo ebtables -A FORWARD -o "rdrbd-tap$2" -j DROP
elif [ "${1:-}" = rejoin ]; then
    for side in -i -o; do
        # Fails once no such rule is left.
        while sudo ebtables -D FORWARD "$side" "rdrbd-tap$2" -j DROP 2>/dev/null; do :; done
    done
elif [ "${1:-}" = same-boot ]; then
    vm_same_boot "$2"
else
    vm "$@"
fi
