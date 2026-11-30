# Changelog

All notable changes to this project are documented in this file. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-01

0.3.0 as published does not compile on current Rust. 0.4.0 does, and moves
the crate to today's toolchain and dependencies. The public API is the same:
the version number rises because the minimum supported Rust moves to 1.89.

### Added

- The minimum supported Rust version is declared: `rust-version = "1.89"`.
- CI on GitHub Actions: `cargo fmt --check`, `cargo clippy -D warnings`, the
  test suite against a Redis service container, and a build on Rust 1.89.0.
- This changelog.
- `Queue` implements `Debug`.

### Changed

- The minimum supported Rust version is 1.89, and the crate is written for
  edition 2024.
- Dependencies: `redis` 1.8, `uuid` 1.29, `serde` 1 with its `derive`
  feature, `serde_json` 1. The separate `serde_derive` dependency is gone.
  This removes the two RustSec advisories that reached 0.3.x through
  `redis` 0.8: RUSTSEC-2026-0592 and RUSTSEC-2024-0421.
- A job is written with `SET … EX` instead of the deprecated `SETEX`, and
  the write and the listing of a new job run as one transaction.
- The polling interval of `work` is derived from a `Duration`: a `freq`
  above 1000 no longer turns the loop into a busy loop, and a `freq` that
  does not divide 1000 keeps its precision.
- Public signatures spell trait objects as `Box<dyn Error>`. The type is the
  same as before.
- `Cargo.lock` is version-controlled, and CI builds with `--locked`.
- `repository` points to `https://github.com/neurophant/rjq`; the manifest
  drops `homepage`, `authors` and `documentation`.
- The README states the requirements and the guarantees the queue gives and
  does not give; its examples need neither `extern crate` nor a bare trait
  object. The crate's examples compile as doc-tests.
- The copyright notice covers 2017–2026.

### Fixed

- `test_job_expired` passes only when the job has expired. Before, any
  panic satisfied it, including a refused connection.

### Removed

- The `[badges]` table of the manifest and the former CI configuration.

[0.4.0]: https://github.com/neurophant/rjq/compare/0.3.0...0.4.0
