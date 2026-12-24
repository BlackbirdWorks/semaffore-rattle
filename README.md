# semaffore-rattle

An OFREP feature-flag relay written in [Rattle](https://github.com/anthropics/rattle): a port of
[semaffore](https://github.com/BlackbirdWorks/semaffore).

**Status: work in progress. Nothing runs yet.**

First speed measurements: [bench/first-pass-2026-12-23](bench/first-pass-2026-12-23/README.md).

Lineage: GO Feature Flag -> semaphore (Go fork) -> semaffore (Rust port) -> semaffore-rattle (this port).

## Scope

- Flag sources: S3 and files, with a disk cache (`cacheDir`). Segments: static, YAML, Valkey.
- Client API: OFREP only, over HTTP/1.1 and HTTP/2, with listener TLS and certificate reload.
- Usage export to Valkey, OpenTelemetry traces and runtime metrics, a load and soak harness.
- x86-64 Linux only.
- Not ported: streams, Prometheus, the admin API.

## Warning about Rattle

Rattle is a research preview. It has not been security audited, and its authors say not to use it for production. This
relay is built with it, and the same warning applies here.

## Building with Rattle

The same sources build with cargo (`task ci`) and with Rattle (`task rattle-build`, `task rattle-test`). The Rattle
build needs x86-64 Linux, [Bazelisk](https://github.com/bazelbuild/bazelisk) installed as `bazel`, and a checkout of
Rattle beside this repository (`../rattle`), at commit `3237c1496bb7` with its compiler bootstrapped to
`rattle/build/rattle`. The first build also fetches the crates of `ffi/tls` from crates.io and compiles them with the
system's C compiler.

`MODULE.bazel` names that checkout by a relative path, so no machine's layout is committed. To use one elsewhere, put
this in `user.bazelrc`, which git ignores, as are resource limits such as `build --jobs=12`:

```
common --override_module=rattle=/path/to/rattle/rattle
```

## Licence

MIT, see [LICENSE](LICENSE). Upstream attributions are in [NOTICE](NOTICE).
