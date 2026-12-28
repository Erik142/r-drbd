#!/usr/bin/env bash
# vm-exec.sh N CMD...: CMD as root on VM N of a running bridge-network lane,
# vm-exec.sh monitor N COMMAND: a command to its QEMU monitor, for tests
# that inject faults. WORKDIR is the lane's.
set -euo pipefail
: "${WORKDIR:?}"
# shellcheck source=vm.sh
. "$(cd "$(dirname "$0")" && pwd)/vm.sh"
VM_NET=bridge
if [ "${1:-}" = monitor ]; then
    shift
    vm_monitor "$@"
else
    vm "$@"
fi
