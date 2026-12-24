# First speed pass, 2026-12-23

A first pass, not a final result: the machine was shared with other builds.

## Conditions

- A 24-core x86-64 Linux machine, shared with other builds.
- File source, 100 flag sets x 20 boolean flags, no stores. Bare process, no container.
- Relay: `taskset 0,2,4,6`. Load generator (semaffore `bench/compare/loadgen`, 32 connections, 5 s warm-up, 20 s):
  `taskset 8-23`, 4 tokio threads.
- Differs from perf3: file source (not S3), flag-19 static (no Valkey segment), no container, bare process.
- Sources: ours `4f56152`; semaffore `4949571` (`cargo --release --locked`, fat LTO, no PGO); Go `563d3fc01` (v1.15.0,
  `CGO_ENABLED=0 -trimpath -ldflags "-s -w"`); rustc 1.100.1, go 1.27.5.

| Label | Build |
|---|---|
| rattle-asis | our cargo build, no release profile |
| rattle-lto | our cargo build, fat LTO, codegen-units 1, strip |
| try-cargo | cargo, from another working tree |
| try-rattle | Bazel fastbuild DEV, unoptimised, not for speed; from another working tree |
| try-rattle-opt | `bazel -c opt`, o3 whole program; from another working tree |
| semaffore | the Rust relay |
| go | the Go relay (Semaphore) |

The `try-*` binaries come from a tree a few commits behind `main`, with uncommitted fixes.

The load wait was 60 s in the first pass and 0 s from try-rattle-opt on. "Noisy" means the 1-minute load was above 8
when the case started. Uncapped throughput is largely generator-limited (about 230k/s): compare CPU per request.
Figures are as the harness printed them; full precision is in `run/<label>.json`.

## Uncapped, second pass (`-q`, load 1-8)

| Build | Case | CPU µs/request | Requests/s | p50 ms | p99 ms | Peak memory (VmHWM) | Load before | Noisy |
|---|---|---|---|---|---|---|---|---|
| semaffore | single | 12.33 | 223334 | 0.14 | 0.272 | 20492 kB | 0.8291015625 | no |
| semaffore | bulk | 14.88 | 224135 | 0.139 | 0.266 | 21376 kB | 2.83837890625 | no |
| semaffore | bulk304 | 11.65 | 232158 | 0.135 | 0.251 | 22992 kB | 4.533203125 | no |
| rattle-lto | single | 16.0 | 210800 | 0.143 | 0.313 | 12348 kB | 4.84375 | no |
| rattle-lto | bulk | 22.93 | 163030 | 0.19 | 0.303 | 13080 kB | 6.20068359375 | no |
| rattle-lto | bulk304 | 16.19 | 209833 | 0.143 | 0.306 | 14424 kB | 6.7998046875 | no |
| rattle-asis | single | 17.01 | 203152 | 0.15 | 0.301 | 13472 kB | 6.57421875 | no |
| rattle-asis | bulk | 24.69 | 152224 | 0.204 | 0.319 | 14172 kB | 7.40869140625 | no |
| rattle-asis | bulk304 | 18.63 | 184341 | 0.168 | 0.306 | 15404 kB | 7.8046875 | no |
| go | single | 15.27 | 214976 | 0.131 | 0.464 | 102996 kB | 7.29345703125 | no |
| go | bulk | 21.68 | 172665 | 0.144 | 0.767 | 102996 kB | 7.142578125 | no |
| go | bulk304 | 13.92 | 232973 | 0.122 | 0.414 | 106696 kB | 7.50390625 | no |
| try-cargo | single | 14.33 | 201235 | 0.148 | 0.382 | 13456 kB | 7.10107421875 | no |
| try-cargo | bulk | 21.89 | 168197 | 0.185 | 0.301 | 14092 kB | 7.37353515625 | no |
| try-cargo | bulk304 | 16.69 | 204974 | 0.147 | 0.307 | 14996 kB | 7.60595703125 | no |
| try-rattle-opt | single | 13.7 | 201666 | 0.151 | 0.34 | 19452 kB | 6.8271484375 | no |
| try-rattle-opt | bulk | 17.77 | 199313 | 0.153 | 0.273 | 20060 kB | 7.1923828125 | no |
| try-rattle-opt | bulk304 | 14.07 | 192942 | 0.159 | 0.345 | 21936 kB | 7.72998046875 | no |

## Uncapped, first pass (load 6-24, noisy)

| Build | Case | CPU µs/request | Requests/s | p50 ms | p99 ms | Peak memory (VmHWM) | Load before | Noisy |
|---|---|---|---|---|---|---|---|---|
| semaffore | single | 12.58 | 215621 | 0.144 | 0.284 | 18660 kB | 7.08642578125 | no |
| semaffore | bulk | 16.09 | 212638 | 0.146 | 0.29 | 19324 kB | 7.35888671875 | no |
| semaffore | bulk304 | 12.18 | 229610 | 0.136 | 0.259 | 21224 kB | 7.40087890625 | no |
| rattle-lto | single | 16.83 | 197816 | 0.154 | 0.302 | 12364 kB | 6.5390625 | no |
| rattle-lto | bulk | 23.18 | 158835 | 0.196 | 0.313 | 12772 kB | 7.36328125 | no |
| rattle-lto | bulk304 | 17.53 | 191461 | 0.161 | 0.299 | 13864 kB | 7.5029296875 | no |
| rattle-asis | single | 24.29 | 126000 | 0.211 | 0.772 | 13520 kB | 6.53076171875 | no |
| rattle-asis | bulk | 40.41 | 81634 | 0.347 | 1.188 | 15200 kB | 13.48486328125 | yes |
| rattle-asis | bulk304 | 31.01 | 85646 | 0.313 | 1.331 | 16360 kB | 11.80859375 | yes |
| go | single | 27.68 | 105231 | 0.214 | 1.546 | 96188 kB | 14.0498046875 | yes |
| go | bulk | 35.06 | 85747 | 0.231 | 2.78 | 96188 kB | 14.00537109375 | yes |
| go | bulk304 | 25.17 | 104271 | 0.2 | 1.946 | 96188 kB | 14.7568359375 | yes |
| try-cargo | single | 25.74 | 99218 | 0.268 | 1.087 | 14400 kB | 13.6474609375 | yes |
| try-cargo | bulk | 22.35 | 163342 | 0.19 | 0.314 | 14680 kB | 11.22021484375 | yes |
| try-cargo | bulk304 | 17.73 | 188300 | 0.163 | 0.31 | 15256 kB | 7.86474609375 | no |
| try-rattle-opt | single | 17.08 | 158474 | 0.188 | 0.44 | 19664 kB | 18.84228515625 | yes |
| try-rattle-opt | bulk | 19.48 | 166754 | 0.183 | 0.355 | 20524 kB | 14.896484375 | yes |
| try-rattle-opt | bulk304 | 17.13 | 160426 | 0.185 | 0.444 | 22460 kB | 13.2734375 | yes |
| try-rattle (dev build, not for speed) | single | 25.38 | 112136 | 0.235 | 1.041 | 20892 kB | 6.67822265625 | no |
| try-rattle (dev build, not for speed) | bulk | 50.05 | 48777 | 0.441 | 4.302 | 21672 kB | 16.9912109375 | yes |
| try-rattle (dev build, not for speed) | bulk304 | 23.64 | 107826 | 0.239 | 1.236 | 23592 kB | 23.70361328125 | yes |

## Capped at 0.5 CPU (`CPUQuota=50%`, `MemoryMax=250M`)

| Build | Case | CPU µs/request | Requests/s | p50 ms | p99 ms | Peak memory (VmHWM) | Load before | Noisy |
|---|---|---|---|---|---|---|---|---|
| semaffore | single | 6.59 | 76005 | 0.214 | 0.35 | 19172 kB | 10.447265625 | yes |
| semaffore | bulk | 12.29 | 40676 | 0.376 | 2.069 | 20124 kB | 7.01708984375 | no |
| semaffore | bulk304 | 5.78 | 86623 | 0.187 | 0.326 | 21000 kB | 4.77587890625 | no |
| rattle-lto | single | 12.25 | 40639 | 0.313 | 0.612 | 11328 kB | 3.80517578125 | no |
| rattle-lto | bulk | 22.35 | 22307 | 0.625 | 54.689 | 11796 kB | 2.505859375 | no |
| rattle-lto | bulk304 | 11.35 | 43884 | 0.285 | 0.588 | 12416 kB | 2.681640625 | no |
| rattle-asis | single | 13.55 | 36714 | 0.356 | 0.668 | 12604 kB | 0.60693359375 | no |
| rattle-asis | bulk | 23.13 | 21596 | 0.645 | 55.089 | 12864 kB | 0.46142578125 | no |
| rattle-asis | bulk304 | 12.0 | 41373 | 0.305 | 0.637 | 13636 kB | 0.30322265625 | no |
| go | single | 14.55 | 34287 | 0.189 | 14.807 | 94196 kB | 2.93896484375 | no |
| go | bulk | 23.89 | 20908 | 0.315 | 73.74 | 94316 kB | 2.669921875 | no |
| go | bulk304 | 13.16 | 37988 | 0.172 | 10.861 | 96364 kB | 1.81591796875 | no |
| try-cargo | single | 13.66 | 36527 | 0.354 | 0.676 | 12364 kB | 1.09912109375 | no |
| try-cargo | bulk | 22.95 | 21745 | 0.638 | 55.008 | 12876 kB | 1.19189453125 | no |
| try-cargo | bulk304 | 12.66 | 39302 | 0.319 | 0.657 | 13544 kB | 1.87744140625 | no |
| try-rattle-opt | single | 13.67 | 36606 | 0.156 | 0.432 | 19804 kB | 2.236328125 | no |
| try-rattle-opt | bulk | 18.75 | 26190 | 0.164 | 83.051 | 20980 kB | 1.47216796875 | no |
| try-rattle-opt | bulk304 | 14.0 | 35750 | 0.163 | 0.448 | 22876 kB | 0.96875 | no |

## Start time and idle memory

Ready is the time from process start to the first 200 from `/readyz`; idle memory is read 3 s later.

| Run | Ready s | Idle VmRSS | Threads |
|---|---|---|---|
| semaffore | 0.0465 | 13648 kB | 7 |
| rattle-lto | 0.0352 | 10944 kB | 23 |
| rattle-asis | 0.0371 | 12292 kB | 23 |
| go | 0.1504 | 85580 kB | 13 |
| try-cargo | 0.0759 | 12404 kB | 23 |
| try-rattle-opt | 0.06 | 17700 kB | 23 |
| try-rattle (dev build, not for speed) | 0.0688 | 19316 kB | 23 |
| semaffore-q | 0.0192 | 17892 kB | 6 |
| rattle-lto-q | 0.0237 | 10968 kB | 23 |
| rattle-asis-q | 0.0234 | 12336 kB | 23 |
| go-q | 0.0308 | 85504 kB | 10 |
| try-cargo-q | 0.0238 | 12200 kB | 23 |
| try-rattle-opt-q | 0.0241 | 17544 kB | 23 |
| semaffore-capped | 0.081 | 17892 kB | 3 |
| rattle-lto-capped | 0.0507 | 10556 kB | 20 |
| rattle-asis-capped | 0.0583 | 11976 kB | 20 |
| go-capped | 0.1169 | 83636 kB | 7 |
| try-cargo-capped | 0.0486 | 11812 kB | 20 |
| try-rattle-opt-capped | 0.0498 | 17748 kB | 23 |

## Answer equality

`eq.py` compares 208 recorded answers from each uncapped run with the semaffore first-pass answers. All 13
`run/*.equality.json` files give status and body equal 208 of 208, and headers (content type, ETag, cache control,
Vary) equal 208 of 208. The 13 files are byte-identical. Capped runs record no answers.

## Reactor thread and context switches

`why.py`, 10 s of single-flag load, uncapped, per request:

| Build | user µs | sys µs | Voluntary context switches | Requests/s |
|---|---|---|---|---|
| semaffore | 7.22 | 5.00 | 0.255 | 218709 |
| rattle-lto | 10.44 | 5.93 | 0.671 | 204680 |

rattle-lto runs a separate `sr-reactor` thread and switches context about 2.6 times as often. This is an observation;
the pass does not show how much of the CPU difference it causes. These figures were copied from the notes taken at the
time: the raw output was not saved, and the `why.py` call in `seq3.sh` failed (`python3 -I` cannot import
`harness`, see `seq3.log`).

## Not measured

- Single-flag h2c (the generator has no HTTP/2).
- S3 source, Valkey segments and any other store.
- Runs in a container.

## Files

- `harness.py`: `gen RUN` writes the flag files and request bodies, `run RUN LABEL go|sr BINARY [capped]` measures one
  binary. `LOADGEN` names the load generator. API keys are random, made by `gen`.
- `build.sh`, `seq.sh`, `seq2.sh`, `seq3.sh`: the commands that were run. Set `BENCH_DIR` and `RATTLE_TRY_DIR`.
- `why.py`, `eq.py`: the context-switch probe and the answer comparison. Run `eq.py` from this directory.
- `seq*.log`, `run/`: raw output. Absolute paths are replaced by `$BENCH_DIR`, and a process list is removed from
  one log.

Left out: the build log, binaries, the generated flag files, API keys and request plans.
