# Security Policy

## Reporting a vulnerability

Please **do not open a public issue** for suspected security
vulnerabilities.

Report privately via GitHub's security advisory flow: **Security →
Report a vulnerability** on this repository. You'll get an acknowledgment
within a few days, and a fix or mitigation plan before any public
disclosure.

## Scope

Reports we care about most:

- The ingest path's handling of what it is sent: OTLP over HTTP (protobuf
  and JSON) and gRPC, compressed bodies, and the write-ahead log read back
  at start.
- The SQL endpoint (`/api/v1/sql`): a question that changes anything, reads
  what it should not, or takes more of a reader than the documented limits
  on time, rows, memory and questions at once allow.
- Tokens (`--tokens`) and workspaces: a request that sends to or asks of a
  workspace its token is not for, or learns of one, on any endpoint.
- How credentials for the object store and the catalog are handled.

Out of scope: denial of service by a holder of a valid token within the
documented limits, and issues in dependencies already fixed upstream.

## Supported versions

Only the latest release line receives security fixes. Siglake 0.x is no
longer maintained.
