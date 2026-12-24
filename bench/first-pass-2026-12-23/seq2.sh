cd ${BENCH_DIR:?}
ulimit -n 10000
export LOADGEN=$PWD/bin/loadgen
while ! grep -q SEQ-DONE seq.log; do sleep 5; done
one() { echo "== $1 $3 $(uptime)"; python3 -I harness.py run run $1 $2 bin/$4 $3 || echo FAILED $1; echo "== done $1 $(uptime)"; sleep 5; }
one try-rattle-opt sr "" sr-rattle-opt
for x in "semaffore sr semaffore" "rattle-lto sr sr-lto" "go go go-relay" "try-cargo sr try-cargo" "try-rattle-opt sr sr-rattle-opt" "rattle-asis sr sr-asis"; do set -- $x; one $1-capped $2 capped $3; done
echo SEQ2-DONE
