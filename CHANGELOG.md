# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed

- Requires talaan-store-redb 0.4.4 and talaan-core 0.4.23 (index keys follow the matching rules).

## [0.4.1] - 2026-12-04

### Changed
- crates.io metadata: homepage and categories.
- talaan-core 0.4.18 (was 0.4.0).

### Fixed
- **A replica of a compacted primary answered time travel that the primary refuses.** It set its own start of
  history from the gaps it saw, which can be lower than where the primary cut, and its answers there could omit or
  misstate entries. It now records the primary's boundary (`x-talaan-compacted-before`, from Talaan 0.6.3) in its
  store before applying each page, and refuses below it as the primary does. A primary without that header changes
  nothing. The store must record the boundary (talaan-store-redb 0.4.2 does); one that can't stops the replica and
  says why, rather than answer below it.
- **A replica restarted behind a compacted primary stopped with "diverged".** Its startup check compared its newest
  event with the primary's, which compaction may have removed. When the primary's boundary is above the replica's
  newest event and that event is gone, the replica now compares the newest of its last 32 events that the primary
  still has, and catches up if it matches; a different event still stops it. If the primary kept none of them, it
  catches up without the check and logs a warning saying so.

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
