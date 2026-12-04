# talaan-replica

Read replicas for Talaan.

Part of [Talaan](https://github.com/talaan-dev/talaan), a lightweight LDAPv3 + SCIM directory server with a full
change history. A replica copies the primary's event log over HTTP (`GET /api/v1/backup`) and then streams new
changes: each request waits on the primary (long-poll) and returns as soon as a change is written. Writes on a
replica get a referral to the primary. `PrimaryReporter` sends failed logins to the primary (or a Raft leader),
so account lockouts apply on every server. A replica of a compacted primary (Talaan 0.6.3 or later) refuses time
travel below the primary's boundary, as the primary does.

```toml
[dependencies]
talaan-replica = "0.4"
```

See [Replication](https://talaan-dev.github.io/docs/guides/replication.html) in the docs.

License: Apache-2.0
