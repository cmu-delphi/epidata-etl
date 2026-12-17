# Secrets

Private files (currently the Airflow connections) are read and written through
`tools/secrets`, so the storage format is a per-developer choice. Nothing changes
unless you opt in.

## Backends

Pick one with `EPIDATA_SECRETS_BACKEND` (for example in your shell profile or direnv).

| Backend | Storage | Notes |
|---|---|---|
| `plain` (default) | `.airflow_connections.local.yaml` | Git-ignored plaintext, as before. |
| `sops` | `.airflow_connections.local.enc.yaml` | Git-ignored, values encrypted with [sops](https://github.com/getsops/sops) + [age](https://github.com/FiloSottile/age). |

## Using sops + age

```sh
age-keygen -o ~/.config/sops/age/keys.txt   # prints your public key (age1...)
export EPIDATA_SECRETS_BACKEND=sops
export SOPS_AGE_RECIPIENTS=age1...          # public key(s) to encrypt for
export SOPS_AGE_KEY_FILE=~/.config/sops/age/keys.txt   # or SOPS_AGE_KEY_CMD
```

Move an existing plaintext file over, then delete it:

```sh
EPIDATA_SECRETS_BACKEND=plain tools/secrets read airflow_connections \
  | tools/secrets write airflow_connections
rm .airflow_connections.local.yaml
```

`just dump-airflow-connections` and `just load-airflow-connections` then use the
encrypted file. The plaintext only ever exists in a pipe and in the container's
temporary directory, which is removed afterwards.

The age private key is itself plaintext on disk by default. To gate it, fetch it
from a password manager with `SOPS_AGE_KEY_CMD` (for example `pass show sops/age-key`)
or use an age hardware plugin.

## Adding another key manager

Add a class to `tools/secrets` with `exists(secret)`, `read(secret) -> bytes` and
`write(secret, data)` methods, and register it in `BACKENDS`. To add another secret,
add an entry to `SECRETS`.
