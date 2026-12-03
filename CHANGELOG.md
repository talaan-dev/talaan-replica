# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- crates.io metadata: homepage and categories.

## [0.4.0] - 2026-11-30

### Changed
- Follow talaan-core 0.4.0 (subschema, computed operational attributes, nested groups, migrated password hashes).

## [0.3.0] - 2026-11-30

### Added
- Streaming: `Config.long_poll`; each request waits on the primary for new events, with no pause between pages.
- `PrimaryReporter` (`new`, `following`): sends failed logins to the primary or the current Raft leader,
  fire-and-forget, so account lockouts apply on every server.

### Changed
- Follow talaan-core 0.3.0; rust-version 1.90.

## [0.2.0] - 2026-11-29

### Changes
- New crate: follow a primary's change log over HTTP, apply it in order, report lag, stop on divergence.
