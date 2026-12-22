#!/usr/bin/env bash
# vm-exec.sh N CMD...: CMD as root on VM N of a running bridge-network lane,
# for tests that inject faults. WORKDIR is the lane's.
set -euo pipefail
: "${WORKDIR:?}"
# shellcheck source=vm.sh
. "$(cd "$(dirname "$0")" && pwd)/vm.sh"
VM_NET=bridge
vm "$@"
