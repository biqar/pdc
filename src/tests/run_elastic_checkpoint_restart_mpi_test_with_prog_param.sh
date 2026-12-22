#!/bin/bash
# Elastic / dual-N checkpoint-restart harness (T15).
#
# Based on run_checkpoint_restart_mpi_multiserver_test_with_prog_param.sh, but
# takes separate server counts for the checkpoint phase and the restart phase:
#   N_old  = n_servers_checkpoint
#   N_new  = n_servers_restart
#
# Flow:
#   1. Start N_old servers (fresh)
#   2. Run checkpoint-phase client (e.g. kvtag_add_scale)
#   3. close_server  → writes metadata checkpoint with checkpoint_server_count=N_old
#   4. Start N_new servers with "restart" (elastic path if N_new != N_old)
#   5. Run restart-phase client (e.g. kvtag_get_verify_scale)
#   6. close_server
#
# Usage:
#   ./run_elastic_checkpoint_restart_mpi_test_with_prog_param.sh \
#       <mpi_cmd> <n_servers_checkpoint> <n_servers_restart> <n_client> \
#       "<checkpoint_test_exe> [args...]" \
#       "<restart_test_exe> [args...]"
#
# Examples:
#   # Scale-up 4 -> 8
#   ./run_elastic_checkpoint_restart_mpi_test_with_prog_param.sh mpirun 4 8 4 \
#       "./kvtag_add_scale 1000 100" "./kvtag_get_verify_scale 1000 100"
#
#   # Scale-down 8 -> 4
#   ./run_elastic_checkpoint_restart_mpi_test_with_prog_param.sh mpirun 8 4 4 \
#       "./kvtag_add_scale 1000 100" "./kvtag_get_verify_scale 1000 100"
#
#   # Same-N control 4 -> 4
#   ./run_elastic_checkpoint_restart_mpi_test_with_prog_param.sh mpirun 4 4 4 \
#       "./kvtag_add_scale 1000 100" "./kvtag_get_verify_scale 1000 100"
#
# Server placement: by default all server ranks pack with "-n N" (single-node OK).
# For one server rank per node (multi-node jobs), set:
#   PDC_ELASTIC_ONE_SERVER_PER_NODE=1
# then with srun the job must reserve at least max(N_old, N_new) nodes.

set -u

extra_cmd=""

if [[ "${SUPERCOMPUTER:-}" == "perlmutter" ]]; then
    # --overlap allows nested srun inside an existing allocation.
    extra_cmd="--mem=25600 --cpu_bind=cores --overlap"
fi

if [ $# -lt 6 ]; then
    echo "Usage: $0 <mpi_cmd> <n_servers_checkpoint> <n_servers_restart> <n_client> \\"
    echo "         \"<checkpoint_test_exe> [args...]\" \"<restart_test_exe> [args...]\""
    exit 1
fi

mpi_cmd="$1"
n_servers_ckpt="$2"
n_servers_restart="$3"
n_client="$4"
ckpt_test_args="$5"
restart_test_args="$6"

if ! [[ "$n_servers_ckpt" =~ ^[0-9]+$ ]] || [ "$n_servers_ckpt" -lt 1 ]; then
    echo "Invalid n_servers_checkpoint: $n_servers_ckpt"
    exit 1
fi
if ! [[ "$n_servers_restart" =~ ^[0-9]+$ ]] || [ "$n_servers_restart" -lt 1 ]; then
    echo "Invalid n_servers_restart: $n_servers_restart"
    exit 1
fi
if ! [[ "$n_client" =~ ^[0-9]+$ ]] || [ "$n_client" -lt 1 ]; then
    echo "Invalid n_client: $n_client"
    exit 1
fi

# Default: pack ranks (-n only). Works on a single-node allocation (4→8, 8→4).
server_layout_ckpt="-n $n_servers_ckpt"
server_layout_restart="-n $n_servers_restart"
if [[ "$mpi_cmd" == "srun" ]]; then
    if [[ "${PDC_ELASTIC_ONE_SERVER_PER_NODE:-0}" == "1" ]]; then
        server_layout_ckpt="-N $n_servers_ckpt -n $n_servers_ckpt --ntasks-per-node=1"
        server_layout_restart="-N $n_servers_restart -n $n_servers_restart --ntasks-per-node=1"
    fi
    if [[ "$extra_cmd" != *"--overlap"* ]]; then
        extra_cmd="$extra_cmd --overlap"
    fi
fi

# Resolve PDC tmp dir the same way the server does (append trailing slash later).
pdc_tmpdir="${PDC_TMPDIR:-./pdc_tmp}"
pdc_tmpdir="${pdc_tmpdir%/}"
server_cfg="${pdc_tmpdir}/server.cfg"

wait_for_server_cfg() {
    local expected_n="$1"
    local timeout_s="${2:-90}"
    local i=0
    local cfg_n=""

    echo "Waiting for ${server_cfg} with n_servers=${expected_n} (timeout ${timeout_s}s)..."
    while [ "$i" -lt "$timeout_s" ]; do
        if [ -f "$server_cfg" ]; then
            cfg_n="$(head -n 1 "$server_cfg" 2>/dev/null || true)"
            if [ "$cfg_n" = "$expected_n" ]; then
                echo "Found ${server_cfg} (n_servers=${cfg_n})"
                return 0
            fi
        fi
        sleep 1
        i=$((i + 1))
    done
    echo "ERROR: timed out waiting for ${server_cfg} with n_servers=${expected_n}"
    if [ -f "$server_cfg" ]; then
        echo "Present file first line: $(head -n 1 "$server_cfg" 2>/dev/null || echo '<unreadable>')"
    else
        echo "File does not exist yet under PDC_TMPDIR=${pdc_tmpdir}"
    fi
    return 1
}

close_servers() {
    local layout="$1"
    echo "Close server: $mpi_cmd $layout -c 2 $extra_cmd ./close_server"
    $mpi_cmd $layout -c 2 $extra_cmd "./close_server" || true
}

read -ra ckpt_parts <<< "$ckpt_test_args"
ckpt_exe="${ckpt_parts[0]}"
ckpt_params="${ckpt_parts[@]:1}"
if [ ! -x "$ckpt_exe" ]; then
    echo "checkpoint test: $ckpt_exe not found or not executable"
    exit 2
fi

read -ra restart_parts <<< "$restart_test_args"
restart_exe="${restart_parts[0]}"
restart_params="${restart_parts[@]:1}"
if [ ! -x "$restart_exe" ]; then
    echo "restart test: $restart_exe not found or not executable"
    exit 2
fi

if [ ! -x ./pdc_server ] || [ ! -x ./close_server ]; then
    echo "Missing ./pdc_server or ./close_server in $(pwd)"
    exit 2
fi

rm -rf "${pdc_tmpdir}" pdc_data
mkdir -p "${pdc_tmpdir}"

echo "===== Checkpoint phase: N_old=${n_servers_ckpt} (clients=${n_client}) ====="
echo "$mpi_cmd $server_layout_ckpt -c 2 $extra_cmd ./pdc_server &"
$mpi_cmd $server_layout_ckpt -c 2 $extra_cmd "./pdc_server" &
server_pid=$!

if ! wait_for_server_cfg "$n_servers_ckpt" 90; then
    kill "$server_pid" 2>/dev/null || true
    close_servers "$server_layout_ckpt"
    exit 3
fi

echo "testing (checkpoint): $ckpt_exe $ckpt_params"
echo "$mpi_cmd -n $n_client -c 2 $extra_cmd $ckpt_exe $ckpt_params"
$mpi_cmd -n $n_client -c 2 $extra_cmd $ckpt_exe $ckpt_params
ret="$?"
if [ "$ret" -ne 0 ]; then
    echo "Checkpoint-phase client failed with $ret"
    close_servers "$server_layout_ckpt"
    exit "$ret"
fi

echo "Close server (checkpoint N_old=${n_servers_ckpt})"
close_servers "$server_layout_ckpt"
# Ensure background launcher has exited before restart with a different N.
wait "$server_pid" 2>/dev/null || true
# Stale cfg must not satisfy the next wait with the wrong N.
rm -f "$server_cfg"

echo "===== Restart phase: N_new=${n_servers_restart} (elastic if N differs) ====="
echo "$mpi_cmd $server_layout_restart -c 2 $extra_cmd ./pdc_server restart &"
$mpi_cmd $server_layout_restart -c 2 $extra_cmd "./pdc_server" restart &
server_pid=$!

# Elastic migrate can take longer than a cold start.
if ! wait_for_server_cfg "$n_servers_restart" 180; then
    kill "$server_pid" 2>/dev/null || true
    close_servers "$server_layout_restart"
    exit 3
fi

echo "testing (restart): $restart_exe $restart_params"
echo "$mpi_cmd -n $n_client -c 2 $extra_cmd $restart_exe $restart_params"
$mpi_cmd -n $n_client -c 2 $extra_cmd $restart_exe $restart_params
ret="$?"

echo "Close server (restart N_new=${n_servers_restart})"
close_servers "$server_layout_restart"
wait "$server_pid" 2>/dev/null || true

exit "$ret"
