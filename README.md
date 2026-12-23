# semaffore-rattle

An OFREP feature-flag relay written in [Rattle](https://github.com/anthropics/rattle): a port of
[semaffore](https://github.com/BlackbirdWorks/semaffore).

**Status: work in progress. Nothing runs yet.**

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

## Licence

MIT, see [LICENSE](LICENSE). Upstream attributions are in [NOTICE](NOTICE).
