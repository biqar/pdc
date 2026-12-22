#!/bin/bash

#module load PrgEnv-gnu
#module load libfabric
#export SUPERCOMPUTER=perlmutter
#
## note: might need for multi-node testing
##export FI_PROVIDER=tcp\;ofi_rxm
#
#export WORK_SPACE=/global/homes/r/raqib/pdc_home
#source $WORK_SPACE/pdc_env.sh
#
#export PDC_TMPDIR=$SCRATCH/pdc_tmp

# Elastic server-count sweep:
#   Suite 1/2: Checkpoint once with N_old + kvtag_add_scale; for each N_new
#              restore that checkpoint, restart, kvtag_get_verify_scale
#   Suite 3:   Multi-restart mutate path: 4 -> 10 (mutate) -> 7 (verify mutated)
#
# Packs ranks with -n (single-node OK). Set PDC_ELASTIC_ONE_SERVER_PER_NODE=1 for 1 rank/node.
#
# Usage (from build bin/):
#   ./benchmark_elastic_server_count.sh
#   RUN_SUITE1=0 RUN_SUITE2=0 RUN_SUITE3=1 ./benchmark_elastic_server_count.sh
#
# Env overrides: MPI_CMD (default srun), N_CLIENT (default 1), NOBJ, NTAG,
#   NDELETE, NADD, NTAG_ADD, RUN_SUITE1/2/3, PDC_TMPDIR

# summarize:
# grep -E '===== |bench_total_|PASS|FAIL|verify_exit' 100K-100__elastic_4.out
# grep -E '===== |bench_total_|PASS|FAIL|verify_exit' 100K-100__elastic_7.out
# grep -E '===== |bench_total_|PASS|FAIL|verify_exit|mutate' 100K-100__elastic_suite3.out

set -u

export SUPERCOMPUTER=perlmutter
export PDC_TMPDIR=$SCRATCH/pdc_tmp_elastic

MPI_CMD="${MPI_CMD:-srun}"
N_CLIENT="${N_CLIENT:-1}"
NOBJ="${NOBJ:-100000}"
NTAG="${NTAG:-100}"
NDELETE="${NDELETE:-1000}"
NADD="${NADD:-1000}"
NTAG_ADD="${NTAG_ADD:-100}"

RUN_SUITE1="${RUN_SUITE1:-1}"
RUN_SUITE2="${RUN_SUITE2:-1}"
RUN_SUITE3="${RUN_SUITE3:-0}"

extra_cmd=""
if [[ "${SUPERCOMPUTER:-}" == "perlmutter" ]]; then
    extra_cmd="--mem=25600 --cpu_bind=cores --overlap"
fi
if [[ "$MPI_CMD" == "srun" ]] && [[ "$extra_cmd" != *"--overlap"* ]]; then
    extra_cmd="$extra_cmd --overlap"
fi

pdc_tmpdir="${PDC_TMPDIR:-./pdc_tmp}"
pdc_tmpdir="${pdc_tmpdir%/}"
server_cfg="${pdc_tmpdir}/server.cfg"

log() {
    local out="$1"
    shift
    echo "$@" | tee -a "$out"
}

# Last matching "… pattern = <float> …" from the run log (server stdout).
extract_last_time() {
    local out="$1"
    local pattern="$2"
    grep -E "${pattern}" "$out" 2>/dev/null | tail -n 1 |
        sed -E "s/.*${pattern}[[:space:]]*=[[:space:]]*([0-9.]+).*/\1/" || true
}

elapsed() {
    # args: t0 t1 (epoch seconds, optional fractional)
    awk -v a="$1" -v b="$2" 'BEGIN { printf "%.6f", b - a }'
}

wall_now() {
    date +%s.%N 2>/dev/null || date +%s
}

server_layout() {
    local n="$1"
    if [[ "$MPI_CMD" == "srun" ]] && [[ "${PDC_ELASTIC_ONE_SERVER_PER_NODE:-0}" == "1" ]]; then
        echo "-N $n -n $n --ntasks-per-node=1"
    else
        echo "-n $n"
    fi
}

wait_for_server_cfg() {
    local expected_n="$1"
    local timeout_s="${2:-180}"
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
    return 1
}

close_servers() {
    local layout="$1"
    echo "Close server: $MPI_CMD $layout -c 2 $extra_cmd ./close_server"
    $MPI_CMD $layout -c 2 $extra_cmd "./close_server" || true
}

log_close_checkpoint_times() {
    local out="$1"
    local label="$2"
    local ckpt close

    ckpt="$(extract_last_time "$out" "Total checkpoint time")"
    if [ -n "${ckpt}" ]; then
        log "$out" "bench_total_checkpoint_s=${ckpt} ${label}"
    else
        log "$out" "bench_total_checkpoint_s=MISSING ${label}"
    fi

    close="$(extract_last_time "$out" "total close time")"
    if [ -n "${close}" ]; then
        log "$out" "bench_total_close_s=${close} ${label}"
    else
        log "$out" "bench_total_close_s=MISSING ${label}"
    fi
}

# Checkpoint once under N_old; leave shards under ${pdc_tmpdir}_ckpt_N${n_old}
checkpoint_once() {
    local n_old="$1"
    local out="$2"
    local layout
    local server_pid
    local t0 t1
    local ret

    layout="$(server_layout "$n_old")"

    log "$out" "===== Checkpoint phase: N_old=${n_old} clients=${N_CLIENT} objs=${NOBJ} tags=${NTAG} ====="
    rm -rf "${pdc_tmpdir}" "${pdc_tmpdir}_ckpt_N${n_old}" pdc_data
    mkdir -p "${pdc_tmpdir}"

    t0="$(wall_now)"
    log "$out" "$MPI_CMD $layout -c 2 $extra_cmd ./pdc_server &"
    $MPI_CMD $layout -c 2 $extra_cmd "./pdc_server" >>"$out" 2>&1 &
    server_pid=$!

    if ! wait_for_server_cfg "$n_old" 180 >>"$out" 2>&1; then
        kill "$server_pid" 2>/dev/null || true
        close_servers "$layout" >>"$out" 2>&1
        log "$out" "wall_server_start_s=FAIL N_old=${n_old}"
        return 3
    fi
    t1="$(wall_now)"
    log "$out" "wall_server_start_s=$(elapsed "$t0" "$t1") N_old=${n_old}"

    log "$out" "testing (checkpoint): ./kvtag_add_scale ${NOBJ} ${NTAG}"
    $MPI_CMD -n "$N_CLIENT" -c 2 $extra_cmd ./kvtag_add_scale "$NOBJ" "$NTAG" >>"$out" 2>&1
    ret="$?"
    log "$out" "kvtag_add_scale exit=${ret}"
    if [ "$ret" -ne 0 ]; then
        close_servers "$layout" >>"$out" 2>&1
        wait "$server_pid" 2>/dev/null || true
        return "$ret"
    fi

    log "$out" "Close server (checkpoint N_old=${n_old})"
    close_servers "$layout" >>"$out" 2>&1
    wait "$server_pid" 2>/dev/null || true

    log_close_checkpoint_times "$out" "N_old=${n_old} phase=checkpoint"

    # Preserve N_old shards for all subsequent N_new restarts.
    rm -f "${pdc_tmpdir}/server.cfg" "${pdc_tmpdir}/obj_id_home_map.bin"
    cp -a "${pdc_tmpdir}" "${pdc_tmpdir}_ckpt_N${n_old}"
    log "$out" "Saved checkpoint backup at ${pdc_tmpdir}_ckpt_N${n_old}"
    return 0
}

# Restore N_old checkpoint, restart with N_new, verify objects.
restart_verify_once() {
    local n_old="$1"
    local n_new="$2"
    local out="$3"
    local layout
    local server_pid
    local t0 t1
    local ret
    local rst
    local backup="${pdc_tmpdir}_ckpt_N${n_old}"

    layout="$(server_layout "$n_new")"

    log "$out" "===== Restart+verify: N_old=${n_old} -> N_new=${n_new} ====="
    if [ ! -d "$backup" ]; then
        log "$out" "ERROR: missing checkpoint backup $backup"
        return 2
    fi

    rm -rf "${pdc_tmpdir}" pdc_data
    cp -a "$backup" "${pdc_tmpdir}"
    rm -f "${pdc_tmpdir}/server.cfg" "${pdc_tmpdir}/obj_id_home_map.bin"

    t0="$(wall_now)"
    log "$out" "$MPI_CMD $layout -c 2 $extra_cmd ./pdc_server restart &"
    $MPI_CMD $layout -c 2 $extra_cmd "./pdc_server" restart >>"$out" 2>&1 &
    server_pid=$!

    if ! wait_for_server_cfg "$n_new" 300 >>"$out" 2>&1; then
        kill "$server_pid" 2>/dev/null || true
        close_servers "$layout" >>"$out" 2>&1
        log "$out" "wall_server_restart_s=FAIL N_old=${n_old} N_new=${n_new}"
        log "$out" "bench_total_restart_s=FAIL N_old=${n_old} N_new=${n_new}"
        return 3
    fi
    t1="$(wall_now)"
    log "$out" "wall_server_restart_s=$(elapsed "$t0" "$t1") N_old=${n_old} N_new=${n_new}"

    # In-process restart cost from server log (same-N or elastic).
    rst="$(extract_last_time "$out" "total restart time")"
    if [ -n "${rst}" ]; then
        log "$out" "bench_total_restart_s=${rst} N_old=${n_old} N_new=${n_new}"
    else
        log "$out" "bench_total_restart_s=MISSING N_old=${n_old} N_new=${n_new}"
    fi

    log "$out" "testing (restart): ./kvtag_get_verify_scale ${NOBJ} ${NTAG}"
    t0="$(wall_now)"
    $MPI_CMD -n "$N_CLIENT" -c 2 $extra_cmd ./kvtag_get_verify_scale "$NOBJ" "$NTAG" >>"$out" 2>&1
    ret="$?"
    t1="$(wall_now)"
    log "$out" "wall_verify_s=$(elapsed "$t0" "$t1") verify_exit=${ret} N_old=${n_old} N_new=${n_new}"

    log "$out" "Close server (restart N_new=${n_new})"
    close_servers "$layout" >>"$out" 2>&1
    wait "$server_pid" 2>/dev/null || true

    log_close_checkpoint_times "$out" "N_old=${n_old} N_new=${n_new} phase=after_verify"

    return "$ret"
}

run_sweep() {
    local n_old="$1"
    local n_new_max="$2"
    local out="$3"
    local n_new
    local fails=0

    : > "$out"
    log "$out" "===== Elastic sweep start: N_old=${n_old}, N_new=1..${n_new_max}, log=${out} ====="

    if ! checkpoint_once "$n_old" "$out"; then
        log "$out" "Checkpoint phase failed for N_old=${n_old}"
        return 1
    fi

    for n_new in $(seq 1 "$n_new_max"); do
        log "$out" "===== Run N_new=${n_new} (from N_old=${n_old}) ====="
        if ! restart_verify_once "$n_old" "$n_new" "$out"; then
            log "$out" "FAIL verify N_old=${n_old} N_new=${n_new}"
            fails=$((fails + 1))
        else
            log "$out" "PASS verify N_old=${n_old} N_new=${n_new}"
        fi
    done

    log "$out" "===== Elastic sweep done: N_old=${n_old}, failures=${fails} ====="
    return "$fails"
}

# Suite 3: 4 -> add -> ckpt; restart 10 -> mutate -> ckpt; restart 7 -> verify mutated
run_suite3() {
    local out="$1"
    local n0=4
    local n1=10
    local n2=7
    local layout
    local server_pid
    local t0 t1
    local ret
    local rst
    local backup0="${pdc_tmpdir}_ckpt_N${n0}"
    local backup1="${pdc_tmpdir}_ckpt_N${n1}"

    : > "$out"
    log "$out" "===== Suite 3 multi-restart: ${n0}->${n1}(mutate)->${n2}(verify) objs=${NOBJ} tags=${NTAG} delete=${NDELETE} add=${NADD} tag_add=${NTAG_ADD} ====="

    # --- Phase A: fresh start N=4, add_scale, checkpoint ---
    if ! checkpoint_once "$n0" "$out"; then
        log "$out" "FAIL Suite3 checkpoint N=${n0}"
        return 1
    fi
    log "$out" "PASS Suite3 checkpoint N=${n0}"

    # --- Phase B: restart N=10 from N=4 ckpt, mutate, checkpoint ---
    layout="$(server_layout "$n1")"
    log "$out" "===== Suite3 restart+mutate: N=${n0} -> N=${n1} ====="
    if [ ! -d "$backup0" ]; then
        log "$out" "ERROR: missing checkpoint backup $backup0"
        return 2
    fi
    rm -rf "${pdc_tmpdir}" pdc_data
    cp -a "$backup0" "${pdc_tmpdir}"
    rm -f "${pdc_tmpdir}/server.cfg" "${pdc_tmpdir}/obj_id_home_map.bin"

    t0="$(wall_now)"
    log "$out" "$MPI_CMD $layout -c 2 $extra_cmd ./pdc_server restart &"
    $MPI_CMD $layout -c 2 $extra_cmd "./pdc_server" restart >>"$out" 2>&1 &
    server_pid=$!

    if ! wait_for_server_cfg "$n1" 300 >>"$out" 2>&1; then
        kill "$server_pid" 2>/dev/null || true
        close_servers "$layout" >>"$out" 2>&1
        log "$out" "wall_server_restart_s=FAIL N_old=${n0} N_new=${n1} phase=mutate"
        log "$out" "bench_total_restart_s=FAIL N_old=${n0} N_new=${n1} phase=mutate"
        return 3
    fi
    t1="$(wall_now)"
    log "$out" "wall_server_restart_s=$(elapsed "$t0" "$t1") N_old=${n0} N_new=${n1} phase=mutate"

    rst="$(extract_last_time "$out" "total restart time")"
    if [ -n "${rst}" ]; then
        log "$out" "bench_total_restart_s=${rst} N_old=${n0} N_new=${n1} phase=mutate"
    else
        log "$out" "bench_total_restart_s=MISSING N_old=${n0} N_new=${n1} phase=mutate"
    fi

    log "$out" "testing (mutate): ./kvtag_mutate_scale ${NOBJ} ${NTAG} ${NDELETE} ${NADD} ${NTAG_ADD}"
    t0="$(wall_now)"
    $MPI_CMD -n "$N_CLIENT" -c 2 $extra_cmd ./kvtag_mutate_scale \
        "$NOBJ" "$NTAG" "$NDELETE" "$NADD" "$NTAG_ADD" >>"$out" 2>&1
    ret="$?"
    t1="$(wall_now)"
    log "$out" "wall_mutate_s=$(elapsed "$t0" "$t1") mutate_exit=${ret} N=${n1}"
    if [ "$ret" -ne 0 ]; then
        close_servers "$layout" >>"$out" 2>&1
        wait "$server_pid" 2>/dev/null || true
        log "$out" "FAIL Suite3 mutate N=${n1}"
        return "$ret"
    fi

    log "$out" "Close server (after mutate N=${n1})"
    close_servers "$layout" >>"$out" 2>&1
    wait "$server_pid" 2>/dev/null || true
    log_close_checkpoint_times "$out" "N_old=${n0} N_new=${n1} phase=after_mutate"

    rm -rf "$backup1"
    rm -f "${pdc_tmpdir}/server.cfg" "${pdc_tmpdir}/obj_id_home_map.bin"
    cp -a "${pdc_tmpdir}" "$backup1"
    log "$out" "Saved checkpoint backup at ${backup1}"
    log "$out" "PASS Suite3 mutate+ckpt N=${n1}"

    # --- Phase C: restart N=7 from N=10 ckpt, verify mutated ---
    layout="$(server_layout "$n2")"
    log "$out" "===== Suite3 restart+verify_mutated: N=${n1} -> N=${n2} ====="
    if [ ! -d "$backup1" ]; then
        log "$out" "ERROR: missing checkpoint backup $backup1"
        return 2
    fi
    rm -rf "${pdc_tmpdir}" pdc_data
    cp -a "$backup1" "${pdc_tmpdir}"
    rm -f "${pdc_tmpdir}/server.cfg" "${pdc_tmpdir}/obj_id_home_map.bin"

    t0="$(wall_now)"
    log "$out" "$MPI_CMD $layout -c 2 $extra_cmd ./pdc_server restart &"
    $MPI_CMD $layout -c 2 $extra_cmd "./pdc_server" restart >>"$out" 2>&1 &
    server_pid=$!

    if ! wait_for_server_cfg "$n2" 300 >>"$out" 2>&1; then
        kill "$server_pid" 2>/dev/null || true
        close_servers "$layout" >>"$out" 2>&1
        log "$out" "wall_server_restart_s=FAIL N_old=${n1} N_new=${n2} phase=verify_mutated"
        log "$out" "bench_total_restart_s=FAIL N_old=${n1} N_new=${n2} phase=verify_mutated"
        return 3
    fi
    t1="$(wall_now)"
    log "$out" "wall_server_restart_s=$(elapsed "$t0" "$t1") N_old=${n1} N_new=${n2} phase=verify_mutated"

    rst="$(extract_last_time "$out" "total restart time")"
    if [ -n "${rst}" ]; then
        log "$out" "bench_total_restart_s=${rst} N_old=${n1} N_new=${n2} phase=verify_mutated"
    else
        log "$out" "bench_total_restart_s=MISSING N_old=${n1} N_new=${n2} phase=verify_mutated"
    fi

    log "$out" "testing (verify_mutated): ./kvtag_verify_mutated_scale ${NOBJ} ${NTAG} ${NDELETE} ${NADD} ${NTAG_ADD}"
    t0="$(wall_now)"
    $MPI_CMD -n "$N_CLIENT" -c 2 $extra_cmd ./kvtag_verify_mutated_scale \
        "$NOBJ" "$NTAG" "$NDELETE" "$NADD" "$NTAG_ADD" >>"$out" 2>&1
    ret="$?"
    t1="$(wall_now)"
    log "$out" "wall_verify_mutated_s=$(elapsed "$t0" "$t1") verify_exit=${ret} N_old=${n1} N_new=${n2}"

    log "$out" "Close server (after verify_mutated N=${n2})"
    close_servers "$layout" >>"$out" 2>&1
    wait "$server_pid" 2>/dev/null || true
    log_close_checkpoint_times "$out" "N_old=${n1} N_new=${n2} phase=after_verify_mutated"

    if [ "$ret" -eq 0 ]; then
        log "$out" "PASS Suite3 verify_mutated N=${n2}"
    else
        log "$out" "FAIL Suite3 verify_mutated N=${n2}"
    fi

    log "$out" "===== Suite 3 done: exit=${ret} ====="
    return "$ret"
}

if [ ! -x ./pdc_server ] || [ ! -x ./close_server ]; then
    echo "Run from build bin/ containing ./pdc_server and ./close_server (cwd=$(pwd))"
    exit 2
fi
if [ ! -x ./kvtag_add_scale ] || [ ! -x ./kvtag_get_verify_scale ]; then
    echo "Missing ./kvtag_add_scale or ./kvtag_get_verify_scale"
    exit 2
fi
if [ "$RUN_SUITE3" = "1" ]; then
    if [ ! -x ./kvtag_mutate_scale ] || [ ! -x ./kvtag_verify_mutated_scale ]; then
        echo "Suite 3 requires ./kvtag_mutate_scale and ./kvtag_verify_mutated_scale"
        exit 2
    fi
fi

rc1=0
rc2=0
rc3=0

if [ "$RUN_SUITE1" = "1" ]; then
    # Suite 1: checkpoint N_old=4, restart+verify for N_new=1..8
    run_sweep 4 8 "100K-100__elastic_4.out"
    rc1=$?
else
    echo "===== Suite 1 skipped (RUN_SUITE1=${RUN_SUITE1}) ====="
fi

if [ "$RUN_SUITE2" = "1" ]; then
    # Suite 2: checkpoint N_old=7, restart+verify for N_new=1..14
    run_sweep 7 14 "100K-100__elastic_7.out"
    rc2=$?
else
    echo "===== Suite 2 skipped (RUN_SUITE2=${RUN_SUITE2}) ====="
fi

if [ "$RUN_SUITE3" = "1" ]; then
    run_suite3 "100K-100__elastic_suite3.out"
    rc3=$?
else
    echo "===== Suite 3 skipped (RUN_SUITE3=${RUN_SUITE3}) ====="
fi

echo "===== Summary: suite1 failures=${rc1}, suite2 failures=${rc2}, suite3 exit=${rc3} (RUN_SUITE1=${RUN_SUITE1} RUN_SUITE2=${RUN_SUITE2} RUN_SUITE3=${RUN_SUITE3}) ====="
if [ "$rc1" -ne 0 ] || [ "$rc2" -ne 0 ] || [ "$rc3" -ne 0 ]; then
    exit 1
fi
exit 0
