cd ${BENCH_DIR:?}
ulimit -n 10000
export LOADGEN=$PWD/bin/loadgen
ps -eo pcpu,comm --sort=-pcpu | head -8
n=0; while [ $(cut -d. -f1 /proc/loadavg) -ge 8 ] && [ $n -lt 180 ]; do sleep 10; n=$((n+10)); done
one() { echo "== $1 $3 $(uptime)"; python3 -I harness.py run run $1 $2 bin/$4 $3 || echo FAILED $1; echo "== done $1 $(uptime)"; sleep 5; }
if [ "$1" = capped ]; then M=capped; S=-capped; else M=""; S=""; fi
one semaffore$S sr "$M" semaffore
one rattle-lto$S sr "$M" sr-lto
one rattle-asis$S sr "$M" sr-asis
one go$S go "$M" go-relay
one try-cargo$S sr "$M" try-cargo
one try-rattle$S sr "$M" sr-rattle
echo SEQ-DONE
