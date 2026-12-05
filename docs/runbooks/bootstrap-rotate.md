# Bootstrap and Key Rotation Runbook

This runbook covers rotating long-lived secrets used by DB Monitor:
`ENCRYPTION_KEY`, `JWT_SECRET`, and API keys.

## Overview

| Secret | Purpose | Rotation Method |
|--------|---------|-----------------|
| `ENCRYPTION_KEY` | Encrypts consumer checkpoints at rest | Re-generate, update, restart consumer workloads |
| `JWT_SECRET` | Signs API access tokens | Set `JWT_SECRET_NEXT`, rotate, clients re-authenticate |
| API keys | Admin/auth access to `/admin` endpoints | Rotate via API (`/admin/keys/<id>/rotate`) |

## 1. ENCRYPTION_KEY Rotation

`ENCRYPTION_KEY` encrypts checkpoint broker positions via Fernet symmetric
encryption with HMAC integrity. All consumer workloads (`SERVICE_ROLE != api`)
require it at startup.

### Before rotating

- Confirm no in-flight batch writes are mid-transaction (`/readyz` should be healthy).
- Have the new key ready: generate with `db_monitor.core.crypto.generate_encryption_secret()`.
- Know which deployments use the key (all consumer replicas).

### Rotation steps

1. **Generate new key**

   ```bash
   uv run python -c "from db_monitor.core.crypto import generate_encryption_secret; print(generate_encryption_secret())"
   ```

2. **Deploy new key to consumer workloads**

   Update `ENCRYPTION_KEY` (or `ENCRYPTION_KEY_FILE`) in the consumer deployment
   environment. Do not remove the old key yet — checkpoints written with the old
   key cannot be decrypted until all replicas have rotated.

3. **Restart consumer replicas one at a time**

   Each replica validates `ENCRYPTION_KEY` at startup and fails closed if missing
   or invalid in production.

4. **Verify checkpoints are readable**

   ```bash
   curl -H "Authorization: Bearer $TOKEN" http://localhost:8000/admin/checkpoints
   ```

   If checkpoints decrypt successfully, the new key is active.

5. **Remove old key**

   Once all consumer replicas are on the new key, remove the old `ENCRYPTION_KEY`
   from the environment.

### Rollback

If checkpoints cannot be decrypted after rotation, revert `ENCRYPTION_KEY` to the
previous value and restart consumer workloads. Checkpoints encrypted with the old
key remain readable.

## 2. JWT_SECRET Rotation

`JWT_SECRET` signs access tokens issued by `/auth/token`. DB Monitor supports
dual-secret rotation via `JWT_SECRET` (current) and `JWT_SECRET_NEXT` (pending).

### Rotation steps

1. **Set the next secret**

   ```bash
   export JWT_SECRET_NEXT=<new-secret>
   ```

   API tokens issued after this point can be signed with either secret.

2. **Verify token validation works**

   ```bash
   curl -X POST -H "X-API-Key: <id.secret>" http://localhost:8000/auth/token
   ```

3. **Promote next to current**

   After all clients have re-authenticated (tokens expire), set:

   ```bash
   export JWT_SECRET=<new-secret>
   unset JWT_SECRET_NEXT
   ```

4. **Restart API workloads**

   Each replica picks up the new `JWT_SECRET` at startup.

### Client impact

- Existing bearer tokens signed with the old `JWT_SECRET` remain valid until
  expiry (default TTL).
- Clients must re-authenticate after `JWT_SECRET_NEXT` is promoted to
  `JWT_SECRET` and the old secret is removed.

## 3. API Key Rotation

API keys are `{id}.{raw_secret}` (argon2 hash). Rotate via the admin API.

### Rotation steps

1. **List current keys**

   ```bash
   curl -H "Authorization: Bearer $TOKEN" \
     http://localhost:8000/admin/keys
   ```

2. **Rotate a key**

   ```bash
   curl -X POST \
     -H "Authorization: Bearer $TOKEN" \
     http://localhost:8000/admin/keys/<key-id>/rotate
   ```

   Returns a new raw secret. The old secret is invalidated immediately.

3. **Update clients**

   Distribute the new `{id}.{new-secret}` to all clients using the key.

### Rollback

If a rotated key breaks clients, generate a new key with the same `id` and
distribute it. Old keys cannot be un-revoked once rotated.

## Emergency Rotation

If a secret is suspected compromised:

1. Rotate all affected secrets immediately using the steps above.
2. Revoke all active bearer tokens (short TTL limits exposure).
3. Rotate all API keys used by potentially compromised clients.
4. Review audit logs (`/admin/audit`) for unauthorized access.

## Verification

After any rotation:

- `/readyz` returns healthy
- Consumer checkpoints decrypt correctly
- `/auth/token` issues valid tokens
- API key clients can authenticate with new secrets
