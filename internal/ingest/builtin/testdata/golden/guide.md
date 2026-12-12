---
title: "Operator guide"
owner: platform
---

# Running mindd

mindd is a memory sidecar. It runs beside one or more agents and keeps
their memory in pluggable backends.

## Install

Download the archive for your platform and unpack it:

```sh
tar xzf mindd_linux_amd64.tar.gz
./mindd --config mindd.yaml
```

The binary needs no other files.

## Configure

| Key | Default | Meaning |
|-----|---------|---------|
| `server.addr` | `:7070` | gRPC listener |
| `http.addr` | `:7071` | HTTP gateway |

- Secrets come from the environment.
- Never put a key in YAML.
  - Not even in a test file.

> Hot reload swaps only the auth verifier, the policy and the log level.

### TLS

Set `server.tls.cert` and `server.tls.key`. See [the TLS page][tls].

[tls]: https://example.com/tls

---

## Troubleshooting

Check the logs first.
