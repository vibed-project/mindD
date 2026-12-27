---
title: SPIFFE workload identity
sidebar_position: 1.5
---

# SPIFFE workload identity (optional)

:::note Not yet released
`server.spiffe` is on `main` and ships in the next release.
:::

On a platform that runs [SPIRE](https://spiffe.io/docs/latest/spire-about/)
or another SPIFFE implementation, mindD can prove who it is, and check who
calls it, with X.509-SVIDs instead of certificate files. It is off by default;
without `server.spiffe` nothing on this page applies and mindD runs as before.

With it, mindD:

- takes its X.509-SVID and trust bundle from the SPIFFE Workload API, and
  serves the next connection with a rotated SVID as soon as the Workload API
  delivers it, without a restart;
- serves the gRPC TCP listener and the HTTP/JSON gateway over mTLS, and refuses
  in the handshake any peer without an SVID from the trust domain whose SPIFFE
  ID is not in `allowed_peers`;
- lets the SPIFFE IDs in `admins` call the Admin service (`admin.inspect`)
  without a token.

:::warning An SVID is not a capability
An SVID says which **service** is calling, not for which tenant, namespace or
Run. Every data call still needs a [capability token](../concepts/capabilities.md),
and the token alone decides what it may do. A call that sends a token is decided
by the token even from an admin SVID.
:::

## Config

```yaml
server:
  grpc:
    tcp: "0.0.0.0:7777"
  http:
    addr: "0.0.0.0:8080"
  spiffe:
    trust_domain: example.org
    socket: unix:///run/spire/agent/public/api.sock   # empty: SPIFFE_ENDPOINT_SOCKET
    allowed_peers:
      - spiffe://example.org/hived/*/keeper
      - spiffe://example.org/mindd-context/*
    admins:
      - spiffe://example.org/ops/mindctl
```

| Key | Meaning |
|---|---|
| `trust_domain` | Required. Peers must hold an SVID from this trust domain. |
| `socket` | The Workload API address. Empty uses `SPIFFE_ENDPOINT_SOCKET`. |
| `allowed_peers` | Required. SPIFFE IDs that may connect. `*` matches one path segment (`spiffe://example.org/hived/*/keeper` matches every hive's Keeper). |
| `admins` | SPIFFE IDs, in the same form, that may call `Admin/ListNamespaces` without a token. Each must also be in `allowed_peers` to connect at all. |

`server.spiffe` replaces `server.grpc.tls` and `server.http.tls`; setting both
is a startup error. mindD waits up to 30 seconds at startup for its first SVID
and does not start without one. The `listening` log lines report
`"security":"spiffe-mtls"`, and a `spiffe workload identity` line names mindD's
own SPIFFE ID. Changing `server.spiffe` needs a restart.

The UDS listener stays plaintext and token-only, as without SPIFFE: its
callers have no SVID, and filesystem permissions guard it. The HTTP/JSON
gateway reaches the gRPC server in process, so it needs no SVID of its own.

## The context plane

`mindd-context` and `mindd-ingest` connect to a mindD that serves with SPIFFE
by presenting their own SVID:

```yaml
mindd:
  addr: "dns:///mindd:7777"
  tls:
    spiffe:
      socket: unix:///run/spire/agent/public/api.sock   # empty: SPIFFE_ENDPOINT_SOCKET
      server_id: spiffe://example.org/mindd/prod       # the ID mindD must present
```

Put their SPIFFE IDs in mindD's `allowed_peers`. Their own listeners, which
agents call, keep `listen.tls`.

## Suggested IDs

From vibeD ADR-0003: `spiffe://<trust-domain>/mindd/<instance>` for mindD,
`spiffe://<trust-domain>/hived/<hive>/keeper` for a hive's Keeper. SPIFFE
identifies services, not Cells or sandboxes: an agent's code keeps using its
Run's capability token, and the services that act for it present their SVIDs.

## What it does not do

- JWT-SVIDs are not accepted as tokens. mindD's tokens are capabilities; a
  JWT-SVID names a service, not a scope.
- Federation: peers from other trust domains are refused.
- No authorization service is called: the allowlist is local configuration.

## In Kubernetes

Mount the SPIRE agent's socket (or the SPIFFE CSI driver's volume) with the
chart's `extraVolumes` and `extraVolumeMounts`, and point `server.spiffe.socket`
at it.
