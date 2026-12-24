# AGENTS.md

Working rules of this repository.

## Context

`semaffore-rattle` is a port of [semaffore](https://github.com/BlackbirdWorks/semaffore), a Rust OFREP feature-flag
relay, to [Rattle](https://github.com/anthropics/rattle): a Rust-like, proof-carrying language, a research preview,
x86-64 Linux only, built with Bazel, with no package registry. The Rattle commit in use is `3237c1496bb7`.

Lineage: GO Feature Flag -> semaphore (Go fork) -> semaffore (Rust port) -> semaffore-rattle (this port). Behaviour is
judged against semaffore first.

Decisions taken:

- Libraries: pure Rattle. Only TLS goes through FFI (rustls behind a port).
- Proof level: proved build, Rust dialect.
- Scope: S3, Valkey, file source, disk cache (`cacheDir`), OFREP over HTTP/1.1 and HTTP/2, listener TLS with
  certificate reload, OpenTelemetry (traces and runtime metrics), and throughput: the request-path structure, usage
  export and a load/soak harness.
- Coverage: 90%, measured by a dual build with rustc and `cargo-llvm-cov` if the dialect compiles under rustc,
  otherwise by our own line instrumenter.
- Process: direct commits to `main`, no pull requests; test driven.

Not ported, as in semaffore: streams, Prometheus, the admin API, a CLI beyond `--version`, a unix socket. Sentinel is
refused.

## Working rules

1. Parity oracle: semaffore's behaviour, fixtures and golden files. A difference is a defect unless it is listed under
   "Declared differences".
2. Test driven, per unit: (a) port the unit's tests and fixtures from semaffore, run them and see them fail for the
   right reason; (b) port the code; (c) make them pass; (d) one signed commit holding both, pushed to `main`. No commit
   to `main` with a red `task ci` (the cargo side: format, clippy, tests and secrets).
3. No panic on input. A panic aborts the whole process and there is no unwinding, so request and reload paths must not
   be able to panic on input: checked or saturating arithmetic, `get()` instead of indexing, typed errors, and the same
   input caps as semaffore (the limits in its rules crate, the loader caps, 64 KiB request body, 1 MiB headers).
   semaffore's fuzz seed corpora run as table tests.
4. Leaks: every task has an owner that joins or cancels it; dropping a task handle aborts it, and there is no detached
   thread or task and no dropped join handle; bounded channels only; a timeout on every outgoing call; immutable
   snapshots swapped whole; `Weak` for dedup caches; no `Rc`/`Arc` cycles; every file descriptor sits in an owning type
   with `Drop`.
5. Hexagonal: core crates import no adapter and no runtime I/O; ports are traits owned by `core`; adapters depend
   inward; wiring is only in the binary. Enforced by Bazel `visibility` on each target, not by a test.
6. Crates are kept to file groups of about 1,000 lines. Write the plain version first, then the proofs the prover
   demands.
7. Builders are Sonnet subagents, at most 4 live, with briefs of under one hour, a state file per work item and no
   nested agents. Each brief names the semaffore paths to port and carries the lineage line. Builders work on disjoint
   crates and run `git pull --rebase` before each push.
8. Heavy runs (`bazel test //...`, soak, compiler bootstrap) go to the machine set aside for them; trim Bazel caches
   there after use.

## Rattle rules

- Proved builds only. Never `proved = False`.
- Never add axioms. The one exception is the TLS FFI boundary, which is an axiom by nature.
- Never weaken a contract to get past the prover. Change the code, or stop and report.
- Sources are Rust dialect: the `.rs` extension selects it. They must not contain `#![dialect(Rust)]`.
- A miscompile found by a parity test is reduced, reported and worked around in the code.
- `unsafe` and external crates are allowed only in `ffi/tls` (the rustls boundary) and in the cargo-only source root
  of `lib/sys` (libc system calls for tests; never part of the Rattle build). The one exception in the Rattle root of
  `lib/sys` is a `from_raw_fd`, which needs a proof or removal once the compiler exists. Each use has a `SAFETY` comment.
- No unofficial prebuilt compiler or toolchain: the compiler comes from our own bootstrap of the pinned upstream commit.
- Community Rattle packages are reference only, never copied.

## Dual build

- Every change is green under both builds: cargo (`task ci`) and Rattle (`task ci-rattle`). A new crate or
  `tests/*.rs` file needs its `BUILD.bazel` entry.
- Cargo CI (`.github/workflows/ci.yaml`) guards every push. A hosted runner has no Rattle compiler, so `task ci-rattle`
  is run on the machine that has it after any change to shared crates and before a release. A change that breaks it is
  fixed at once.
- Not in the Rattle build yet: the crates above `lib/rt` without a `BUILD.bazel`, and the tests that a `BUILD.bazel`
  comments out as cargo only.
- TLS in the Rattle build: `lib/tls` takes `src/ffi_rattle.rs` in the place of `ffi.rs` (the `rattle` feature), and its
  axioms are listed one by one in `lib/tls/axioms.bzl`. A test or a binary that links it names those `axioms`,
  `rust_deps` and `foreign_stack`. An import is added to both files or to neither.
- In the Rust dialect arithmetic overflow and indexing panic, and a panic aborts the process. The proof covers memory
  safety and the contracts of system calls, not freedom from panics, so working rule 3 stays mandatory.
- Domain crates list in `visibility` who may depend on them, so that Bazel refuses a dependency against the direction.
  An adapter is not visible to a domain crate.

Dialect, do and don't:

| Don't | Do |
|---|---|
| `cache.peek("key")`, a `str` or slice as a generic `?Sized` parameter | `cache.peek(&owned)` or `cache.peek::<&str>(&key)` |
| `include!`, `include_bytes!` | a `mod` file; `include_str!(..).as_bytes()` or a byte literal |
| a string or constant of 64 KiB or more, or a large constant aggregate | parts joined at run time (`to_owned() + ..`, `vec![b'c'; n]`) |
| `std::process::Command` | the call itself, or leave the test to cargo and say so in `BUILD.bazel` |
| closures in a `const` initializer | `fn points() -> Vec<Point>` |
| a generic `async move` block boxed as a `'static` trait object | a named `async fn` with `'static` bounds |
| `#[derive(Debug)]` over a std type that may lack it | write the `impl` |
| computed flags, families or lengths given to `std::os::linux` | branch and pass literals; paths end in NUL |
| rely on `HashMap` order or on `HashMap::new()` for outside keys | `lib/hashseed` or `BTreeMap` |
| a `pub async fn` whose future holds a closure while another crate awaits it (compiler bug: the MIR "fails its type check") | start the work before the first await and hold only its handle, or loop over a named future (`Registered::ready`) and make the call inline, as `lib/rt`'s sockets do |
| `HashSet<String>` where another crate's port says `HashSet<String, RandomState>` | name the hasher: the default is another type |
| an array of long `include_str!`s, or `map_or_default` | `push_str` each part; `map(..).unwrap_or_default()` |
| consume a boxed trait object (a `self: Box<Self>` method) in an `async` block that has to be `Send`: `Box::pin(async move { let span = start(); work().await; span.finish() })` | hand it to a plain fn: `.. work().await; end_span(span)` (or make the block an `async fn`) |
| await while something a `match` took from a parser is still in the function (`let (used, event) = parser.feed(&buf)?; match event { .. None => io.read(..).await }`) | parse in a plain fn that answers what to do next, and await in the caller |
| build a value from borrowed parts in the `async` fn that then awaits, if Rattle has no proof for sending its future | build it in a plain fn and keep only what is used after the `await` |
| one `async fn` whose match arms await different routes, when the proof of the method that awaits it does not check | give each route its own `async fn` |
| `watch::Receiver::wait_for` in a future that another crate awaits: it holds its predicate | `Receiver<bool>::wait_true`, or loop over `borrow_and_update` and `changed` |
| a closure (or an `impl Fn` parameter) in a future that another crate awaits | a `fn` item, a `&dyn` or concrete argument, or a named `async fn`; failing that, box the dependency's future as below |
| remove the boxed futures marked `TODO(rattle-route)` (in `core`, `http`, `otel` and `semaffore`) | keep them until the compiler proves the plain `async fn` |

Every rule sets `crate_edition = "2021"` and `const_eval = True`, and lists std in `deps`. A crate that calls the system
needs `proofs/Lib.antt` naming the default tactic.

## Repository layout

```
MODULE.bazel            bazel_dep(rattle) + local_path_override(../rattle/rattle)
Taskfile.yml            build, test, lint, coverage, soak, bench, ci
AGENTS.md  CLAUDE.md    these rules
NOTICE  README.md
lib/                    replacements for external crates (no domain knowledge)
  rt/                   epoll reactor, timers, worker pool, tasks, channels
  hashseed/             maps and sets with a randomly seeded hasher
  crypto/               sha1, sha256, hmac, base64, hex, constant-time compare, fnv
  json/                 reader, writer, Go-compatible encoder
  yaml/                 event parser (libyaml behaviour)
  xml/                  minimal pull reader (S3 list, STS answers)
  time/                 RFC 3339, UTC, durations (Go duration syntax)
  lru/                  bounded LRU
  tls/                  port trait + FFI adapter over rustls (buffer in, buffer out)
  http1/ h2/ httpclient/  wire protocols, server and client side
  resp/                 Valkey protocol codec
crates/                 the port, same names and dependency direction as semaffore
  rules/ config/ eval/ core/      domain and ports
  file/ s3/ valkey/ otel/ http/   adapters
  semaffore/                      binary and wiring
  testhelpers/                    fakes, fixtures, conformance tables
bench/                  loadgen, compare harness, soak
tools/coverage/         dual-build manifest or instrumenter
ffi/tls/                the one Rust crate (rustls facade)
```

Dependency direction: `yaml <- config <- eval <- core <- {file, s3, valkey, otel, http} <- binary`, `rules <- eval`.

Ports owned by `core`, as in semaffore: `Source`, `Store`, `UsageSink`, `SnapshotCache`, `Ticker`, `Elapsed`,
`Waiter`, `Clock`, `Tracer`, `Span`. New ports for what Rust crates hid in semaffore: `TlsSession` (`lib/tls`),
`Resolver` and `Dialer` (`lib/rt`), `HttpSend` (`lib/httpclient`), `Random`.

## Declared differences

These cannot be closed in Rattle today.

1. No per-request panic recovery (a panic aborts). Mitigation: working rule 3, plus restart by the orchestrator.
2. x86-64 Linux only (no arm64 image).
3. TLS is rustls through FFI: its contract is an axiom, outside the proof.
4. AWS SDK and GLIDE behaviours are re-implemented from their documented defaults; tests prove them only against
   gopherstack and Valkey 9.1.
5. HTTP/1.1 refuses `Content-Length` with `Transfer-Encoding`, which hyper and Go take (kept stricter than Go, so that
   no request can be smuggled), and `Transfer-Encoding` on HTTP/1.0, which Go ignores. It refuses two `Host` headers and
   a chunk size over 16 hex digits, as Go does and hyper does not.
6. HTTP/1.1 caps what hyper leaves open: padding after a chunk size counts against the extension cap; the client
   refuses `Content-Length` with `Transfer-Encoding` and a transfer coding other than `chunked`, takes at most 16
   interim answers and counts them against the head cap.
7. Follows Go, differs from semaffore: HTTP/2 forgets a stream it reset once the `RST_STREAM` is written (later data is
    `STREAM_CLOSED`, not counted as a local reset; a later header block is a connection error).
8. HTTP/2: queued `RST_STREAM` frames are sent ahead of `GOAWAY`, so that no reset is lost (h2 drops unsent ones; Go
    writes the `GOAWAY` first and, on an error, drops the rest).
9. Follows Go, differs from semaffore: an HTTP/2 window update is due from 4096 released octets (h2: half the window);
    it is queued at write time.
10. No panic branch in background spans: a panic aborts, so there is nothing to record.
11. S3 listing requests `encoding-type=url` (the XML reader needs it) and decodes only an answer that says so.
12. `race2`/`race3` are priority-ordered where `tokio::select!` is unbiased, so the stop branch is first.
13. The listener picks the certificate when the session is made, not at `ClientHello` (a property of the FFI facade).
14. While a request is answered at most 64 KiB of pipelined bytes are read ahead (hyper reads up to its head cap).
15. Log targets of the segment lines are `semaffore_core::segments`, not the submodule that wrote them.
16. Follows Go, differs from semaffore: a cleartext connection is HTTP/2 only with the whole preface (else HTTP/1.1), and
    the preface on an HTTP/1.1 connection is answered `400`.
17. Follows Go, differs from semaffore: HTTP/2 answers `204`, `304` and an empty answer to `HEAD` carry no
    `content-length`.
18. Follows Go, differs from semaffore: HTTP/2 sends no keepalive ping (semaffore: after 60 s of silence, 20 s to answer).
19. Follows Go, differs from semaffore: HTTP/2 answers `100 Continue` when an expected body is first read.
20. Follows Go, differs from semaffore: HTTP/1.1 answers a `Transfer-Encoding` other than one `chunked` with `501`, and an
    `Expect` without `100-continue` with `417`; `100-continue` may stand in a list.
21. Follows Go, differs from semaffore: HTTP/2 closes a connection, with no `GOAWAY`, when the client preface has not
    come within 10 s or no frame has followed it within 2 s; a request body over HTTP/2 that does not end within the read
    time (30 s) fails to be read.
22. Follows Go, differs from semaffore: an HTTP/1.1 request other than `CONNECT` without a `Host` field is answered
    `400` with the text of `net/http`.

Anything else found during the port is stopped and reported, not added here silently.

## Verification

- Per commit: `task ci` (format, clippy, tests, secrets). CI adds the 90% line coverage gate over the workspace
  (`task coverage`) and the rows against the emulators (`task emulator`).
- Per milestone: the acceptance suite (semaffore's black-box rows) and the differential run against a semaffore release
  build on the same bootstrap file, flags and requests: status, headers and bodies byte-identical. Never loosen the
  comparison to make a row pass. An accepted difference is listed with its reason, and its entry is removed once the
  row matches.
- Emulators: gopherstack 1.10.4, Valkey 9.1 (standalone, cluster, TLS, read-only replica).
- End: soak test green, leak counters flat, a three-way benchmark table (semaphore, semaffore, semaffore-rattle), the
  parity checklist fully ticked.

## Behaviour carried over from semaffore

- Reading a document: unknown keys are errors where semaphore's reader is strict. A bootstrap key that semaphore knows
  and this relay does not implement is ignored, the relay starts, and one `warn` line names it. Refused all the same:
  what the relay cannot run without or what would widen exposure (flags, segments or usage counts through a connection
  with no adapter, Sentinel, a unix socket, `tls.serverName`, an S3 `caBundleFile`); a flag set file or segment
  definition that names such a connection keeps its flag set from being served, with an `error` line.
- UTC everywhere: a zone-less time is UTC; internal times and output are UTC.
- Spans follow the Go relay. A new outgoing call adds a client span. Background passes have their own root spans, never
  under a request. No span carries evaluation context, targeting key, flag value, credential or error text, except what
  the `spanAttributes` setting names; headers that carry a credential never go on a span.
- The log level applies to the relay's own code; no level opens wire logs that could quote a secret.

## Code rules

- Make invalid states unrepresentable: enums with data, not flag fields or optional pairs; newtypes for identifiers
  (flag key, flag set, variation, segment, API key, connection name); parse at the edge, pass typed values inward.
- Errors are values: `Result` everywhere, one typed error enum per library crate, context where an error crosses a
  crate. No `unwrap`, `expect` or `panic` outside tests. No stringly errors and no boxed `dyn Error` in a library crate.
  Messages are lower case without a trailing full stop.
- Typed structs for known keys; generic maps only for user data (flag variations, metadata, evaluation context) and
  free-form `client` blocks.
- Borrow by default, own at boundaries. Clones are written out. No object pools for request data.
- Small traits at the consumer, concrete types on hot paths, a trait object or generic only where a second
  implementation exists (a test double counts).
- A map or set whose keys someone outside the relay may choose (header names, query and JSON keys, context attributes,
  targeting, segment, flag and object keys, Valkey reply keys, stored members) is made by `lib/hashseed`, or is a
  `BTreeMap`. Rattle's `HashMap::new()` has a fixed seed, so chosen keys can all collide. `lib/hashseed` holds the one
  process-wide value allowed by the rule on global state.
- Shared state is an immutable snapshot swapped whole, with no lock around a mutable map on the request path. The only
  exceptions are those semaffore makes (sharded segment LRU, lookups in flight, the config-sync slot per flag set, the
  bulk tag memo, the rule-failure log budget); none is held across a wait.
- Async: no lock across an `await`; no blocking call on an executor thread (file and DNS work go to the blocking pool).
- Explicit conversions (`From`, `TryFrom`), not `as`.
- Private by default; every public item has a doc comment that names its errors.
- Functions do one thing, return early and take at most 5 parameters.
- Private struct fields. A type that holds a credential redacts it in `Debug`. `Option` over sentinel values.
- Match exhaustively on enums of this repository; no catch-all arm.
- No wildcard imports except a prelude; imports keep their names, no aliases.
- `Default` only when the default is safe.
- No global state. Context is passed explicitly; the logger comes from the request or task context, not from a
  parameter or a global. The environment and file system roots are passed in as values.
- No print debugging, no commented-out code, no compiler warnings.
- Comments say why, never what. No comment repeats a name, a task or a prompt.

## Secrets

- No secrets, not even fake ones, in code, tests or docs. A test keeps a secret-looking value base64-encoded and
  decodes it.
- Logs, error texts and spans never carry keys, ids, targeting keys, user data or key fragments. The bootstrap names
  where a secret lives; the value is not kept in a type that prints it.

## Testing

- Black-box tests through the public API.
- Table tests: named, independent, order-free cases that can run in parallel; the case name is in every assertion
  message; the expected value is written out and compared whole. Errors are asserted by variant.
- Time, waiting, randomness and I/O are injected through traits.
- No sleeps in tests. Wait on the event or resource itself: a signal of the code under test, a bounded poll of the real
  condition, or a manual clock or waiter. If there is nothing to wait on, add the signal to the code.
- A network test listens on port 0 and reads the assigned address. No test changes the process environment.
- Adapters are tested against the real service or an emulator, not a mock of a client.
- Port the semaffore test together with its code: same rows, same names where they map.
- Every parser of outside input has seed rows from the semaffore and Go fuzz corpora; a crash becomes a named row.

## Benchmarks

Never run two benchmarks at once. Never change a benchmark to meet a target. Compare like for like, with caches off or
stated. Benchmarks report; they do not gate a commit.

## Commits

- Conventional Commits, signed; the message says why.
- Each builder works in its own git worktree.
- Gate commands are never piped in a way that hides their exit status.
- A rebase is followed by `cargo metadata` and `git status`: lock file entries have been dropped silently.
- A push that push protection blocks is never passed with its unblock link: change the fixture.
- No machine-local paths, host names, personal addresses or session links in the repository or in commit messages.
