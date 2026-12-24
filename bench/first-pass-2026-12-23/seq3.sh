cd ${BENCH_DIR:?}
ulimit -n 10000
export LOADGEN=$PWD/bin/loadgen
while ! grep -q SEQ2-DONE seq2.log; do sleep 5; done
one() { echo "== $1 $(uptime)"; python3 -I harness.py run run $1 $2 bin/$3 || echo FAILED $1; echo "== done $1 $(uptime)"; sleep 3; }
one semaffore-q sr semaffore
one rattle-lto-q sr sr-lto
one try-rattle-opt-q sr sr-rattle-opt
one try-cargo-q sr try-cargo
one go-q go go-relay
one rattle-asis-q sr sr-asis
python3 -I why.py
echo SEQ3-DONE
