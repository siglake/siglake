# Dependency advisory decisions

The advisory gate remains enabled. Exceptions apply to named advisory IDs,
not entire crates or future reports. Compatibility checks and passing tests do
not establish that an affected API is unreachable.

## November 2026 patch updates

The Parquet minimum is 58.4.2 and the URL minimum is 2.5.9, addressing
[RUSTSEC-2026-0595](https://rustsec.org/advisories/RUSTSEC-2026-0595.html) and
[RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592).
Neither advisory is ignored. The Parquet patch also requires compatible Arrow
58.4.2 components; URL requires form_urlencoded 1.2.3. Review the resolved
lockfile and the WAL workspace allocation inventory when those components
change.

The v0.4.1 release lockfile contains Parquet 58.4.1 and URL 2.5.8. These
dependency versions are affected; that alone does not demonstrate an
application exploit. Siglake's storage writer enables Bloom filters, and
patched Iceberg enables the Parquet encryption feature. Source inspection did
not find an application encryption-properties setter or a direct URL origin
call. That limited search does not rule out transitive reachability or justify
retaining either older version. The patch is a fix for future artifacts, not a
claim about rewriting existing data or the contents of deployed binaries.

Kube 4.2.1 addresses
[RUSTSEC-2026-0600](https://rustsec.org/advisories/RUSTSEC-2026-0600.html) by
restricting its OpenSSL certificate store to the configured cluster roots.
The v0.4.1 lockfile contains kube-client 4.2.0. Pin-project-lite 0.2.17 was
yanked after that release; the current lockfile uses 0.2.19.

## Maintenance exceptions

As of 2026-11-25, the following maintenance advisories have no patched release.
The narrow exceptions in deny.toml retain the current dependency families while
a compatible migration is evaluated.

| Advisory | Locked crate | Required parents |
|---|---|---|
| [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543) | chrono 0.4.45 | Arrow, DataFusion, Parquet, object_store, SQLx, and local crates |
| [RUSTSEC-2026-0555](https://rustsec.org/advisories/RUSTSEC-2026-0555) | chrono-tz 0.10.4 | Arrow and DataFusion |
| [RUSTSEC-2026-0542](https://rustsec.org/advisories/RUSTSEC-2026-0542) | humantime 2.4.0 | object_store and the local load generator |

Changing only local time APIs would leave these transitive requirements in
place. There is no blanket exception for vulnerabilities in these crates.

Owner: the Siglake dependency-maintenance workstream, tracked by task #8365
(source assessment owner: signoz_backend_research; disposition reviewed by the
release owner). Revisit by **2026-12-25**, or during the next
Arrow/DataFusion/object_store upgrade, whichever comes first. Record compatible
maintained upstream versions or an explicit migration plan; remove each
exception when its affected crate leaves the actual resolved graph. This date
is a review obligation, not an automatically enforced cargo-deny expiry.
