#!/usr/bin/env bash
# vm-exec.sh N CMD...: CMD as root on VM N of a running bridge-network lane,
# vm-exec.sh monitor N COMMAND: a command to its QEMU monitor,
# vm-exec.sh replace N: VM N powered off and booted with a blank data disk,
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
    size=$(stat -c %s "$WORKDIR/data$2.raw")
    vm_power_cut "$2"
    rm -f "$WORKDIR/data$2.raw"
    truncate -s "$size" "$WORKDIR/data$2.raw"
    vm_start "$2" "${WORKER_MEM:-5120}"
    vm_ssh_up "$2"
else
    vm "$@"
fi
