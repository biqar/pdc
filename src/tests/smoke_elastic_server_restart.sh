#!/bin/bash
# T15 smoke wrapper: elastic scale-up 4->8 and scale-down 8->4.
#
# Run from the build runtime directory that contains pdc_server, close_server,
# kvtag_add_scale, and kvtag_get_verify_scale (usually CMAKE_RUNTIME_OUTPUT_DIRECTORY).
#
# Packs multiple server ranks with -n (single-node allocations are fine).
#
# Usage:
#   ./smoke_elastic_server_restart.sh [mpi_cmd] [n_client]
#
# Defaults: mpi_cmd=mpirun, n_client=4

set -euo pipefail

mpi_cmd="${1:-mpirun}"
n_client="${2:-4}"
script_dir="$(cd "$(dirname "$0")" && pwd)"
runner="$script_dir/run_elastic_checkpoint_restart_mpi_test_with_prog_param.sh"

if [ ! -x "$runner" ]; then
    echo "Missing executable harness: $runner"
    exit 2
fi
if [ ! -x ./pdc_server ] || [ ! -x ./close_server ]; then
    echo "Run from a directory that contains ./pdc_server and ./close_server"
    exit 2
fi
if [ ! -x ./kvtag_add_scale ] || [ ! -x ./kvtag_get_verify_scale ]; then
    echo "Missing ./kvtag_add_scale or ./kvtag_get_verify_scale"
    exit 2
fi

echo "===== Smoke: elastic scale-up 4 -> 8 ====="
"$runner" "$mpi_cmd" 4 8 "$n_client" \
    "./kvtag_add_scale 200 20" \
    "./kvtag_get_verify_scale 200 20"

echo "===== Smoke: elastic scale-down 8 -> 4 ====="
"$runner" "$mpi_cmd" 8 4 "$n_client" \
    "./kvtag_add_scale 200 20" \
    "./kvtag_get_verify_scale 200 20"

echo "===== Smoke: same-N control 4 -> 4 ====="
"$runner" "$mpi_cmd" 4 4 "$n_client" \
    "./kvtag_add_scale 200 20" \
    "./kvtag_get_verify_scale 200 20"

echo "===== Elastic smoke tests passed ====="
