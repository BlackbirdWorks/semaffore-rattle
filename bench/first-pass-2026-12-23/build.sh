set -x
export PATH=$HOME/.cargo/bin:/usr/local/go/bin:$PATH
B=${BENCH_DIR:?}
uptime
cd $B/src && CARGO_TARGET_DIR=$B/target cargo build --release -p semaffore && cp $B/target/release/semaffore $B/bin/sr-asis
CARGO_TARGET_DIR=$B/target-lto CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_STRIP=true cargo build --release -p semaffore && cp $B/target-lto/release/semaffore $B/bin/sr-lto
cd $B/ref-semaffore && CARGO_TARGET_DIR=$B/target-ref cargo build --release --locked -p semaffore -p loadgen && cp $B/target-ref/release/semaffore $B/bin/semaffore && cp $B/target-ref/release/loadgen $B/bin/loadgen
cd $B/go-src && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o $B/bin/go-relay ./cmd/relayproxy
cp ${RATTLE_TRY_DIR:?}/run/relay-rattle $B/bin/sr-rattle
ls -l $B/bin; rustc -V; go version; uptime
echo BUILD-DONE
