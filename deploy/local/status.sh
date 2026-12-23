#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
guard
kc get nodes -o wide --show-labels | cut -c1-200
kc get pods -A
