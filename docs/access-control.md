# Access control and single sign-on

[中文](access-control.zh-CN.md)

> Applies to Amberlog 0.2.0.

This document is for the people who operate Amberlog. It tells you how to issue tokens with limited permissions, how to let people log in to the search UI with their company account through OIDC, and where the authorization of Amberlog ends.

If you upgrade from 0.1.0 and change nothing, `auth.token` works as before: it is the token of an administrator. Everything in this document is optional.

The configuration keys are in the [Configuration reference](configuration.md). The HTTP interface is in the [API reference](api.md).

## 1. How a request is judged

### 1.1 Three kinds of credentials

When `auth.enabled` is true (the default), requests under `/api/`, `/metrics` and `/iceberg/` must carry one valid credential in the request header `Authorization: Bearer <token>`:

| Credential | Where it comes from | What it can do |
|---|---|---|
| `auth.token` | The configuration of Amberlog | Everything: it is an administrator |
| Service token | `amberlog token new` generates it. You register its hash in the authorization file (section 2) | What its entry in the authorization file grants |
| Identity-platform token | Your OIDC identity platform issues it, as a JWT access token | What the authorization file grants to the groups, the user or the client in the token (section 3) |

- Amberlog takes the identity only from the credential. Request headers such as `X-Forwarded-User` have no effect.
- Amberlog does not lock a credential after failed attempts. To limit attempts by source address, use a reverse proxy.

### 1.2 Six roles

| Role | Identifier | What it can do |
|---|---|---|
| Writer | `writer` | Write to the datasets in its scope (`_json`, `_sent`) |
| Querier | `querier` | Search the datasets in its scope (`_search`) and list their fields (`_fields`); see the rows of these datasets in the system tables; find their tables through the Iceberg catalog |
| Catalog reader | `catalog_reader` | Find the tables in its scope through the Iceberg catalog, and nothing else |
| Governance viewer | `governance_viewer` | See the rows of the datasets in its scope in `_ledger`, `_reconciliation` and `_alert_evaluations`. It cannot search the datasets themselves, and `_field_profile` gives it no rows |
| Metrics reader | `metrics_reader` | Read `/metrics`, with the series of all datasets |
| Administrator | `admin` | All of the above, for all datasets |

- One credential can have several grants. Its permissions are the sum of all of them.
- There are only these six roles. You cannot define your own.
- `GET /api/version` accepts any of the six roles. `/healthz`, `/readyz` and the UI pages need no credential.
- Alert rules are evaluated with the identity of the system. The authorization file does not affect them.

### 1.3 Scope: which datasets

The scope of a grant is a list of dataset names. Each item has one of three forms:

| Form | Example | Matches |
|---|---|---|
| Exact name | `app` | Only the dataset `app` |
| Prefix | `app_*` | Datasets whose name starts with `app_`, such as `app_web`. Not `app` and not `apple` |
| All | `*` | All datasets |

### 1.4 Responses when access is refused

| Case | Response |
|---|---|
| No credential, or a credential that is wrong or expired | HTTP 401, `reason` `unauthorized` |
| No role for this endpoint | HTTP 403, `reason` `forbidden` |
| Writing to a dataset outside the writer scope | HTTP 403, `reason` `forbidden`, whether or not the dataset exists |
| Searching, listing the fields of, or getting the catalog table of a dataset outside the scope | The same response as for a dataset that does not exist: 400 `stream_not_found`, or 404 in the catalog. So nobody can use it to find out which datasets exist |

In the system tables, rows that the credential cannot see are left out, without an error. In `_alert_evaluations`, the rows of rules that query a system table, the rows of the built-in rule `missed_collection` and the rows that 0.1.0 wrote appear only to credentials whose scope is all datasets.

A refused request leaves nothing behind: no dataset is created, and no record and no count is written.

## 2. Service tokens and the authorization file

### 2.1 Generate a token

```sh
amberlog token new
```

The command writes two lines: the token, and its hash. An example (each run gives different values):

```text
amb_0000000000000000000000000000000000000000000
sha256:3cf66a6e325a0ec362c861402f40ffd62de2cdd30330cc488c29e00d72427fa5
```

1. Put the first line into the configuration of the program that uses the token.
2. Put the second line into the authorization file.
3. Clear the terminal output.

Amberlog does not keep the token itself. If you lose it, generate a new one. The command needs no configuration and no connection, so you can run it on any machine. Only tokens from this command can be registered: the hash of a password that you made up yourself has no effect.

### 2.2 Write the authorization file

The authorization file is a TOML file. An example, `/etc/amberlog/authz.toml` (replace the hashes with your own):

```toml
format_version = 1

# Operators: replaces auth.token
[[tokens]]
name = "ops-admin"
hashes = ["sha256:3cf66a6e325a0ec362c861402f40ffd62de2cdd30330cc488c29e00d72427fa5"]
grants = [{ role = "admin" }]

# A collector: can write only to datasets that start with app_, and only with these two source identifiers
[[tokens]]
name = "collector-web"
hashes = ["sha256:9233283d259946b885f281cc90057e130a3e5e0cb99cdd4f03d9db3ad93489b3"]
grants = [{ role = "writer", streams = ["app_*"] }]
sources = ["web-01", "web-02"]

# Prometheus: can read only /metrics
[[tokens]]
name = "prometheus"
hashes = ["sha256:d2d68579dc1dd4ad71dc05d1fe3508e21afa28bc5eaeafb44aecbaea632520f9"]
grants = [{ role = "metrics_reader" }]

# An external engine: can find only the tables that start with app_, until the time in expires_at
[[tokens]]
name = "spark-etl"
hashes = ["sha256:6c21d61b69b915800368c0832091bc528be66ad28f3604886e1337bac6df4eb7"]
grants = [{ role = "catalog_reader", streams = ["app_*"] }]
expires_at = "2027-06-30T00:00:00+08:00"
```

The keys of a `[[tokens]]` entry:

| Key | Required | Description |
|---|---|---|
| `name` | Yes | Name of the entry. Matches `^[a-z0-9][a-z0-9_-]{0,63}$`. Different for each entry. The log shows it as `token:<name>` |
| `hashes` | Yes | One or more hash lines from `amberlog token new`. Each hash can appear only once in the file |
| `grants` | Yes | One or more grants. Each has `role` and, for `writer`, `querier`, `catalog_reader` and `governance_viewer`, also `streams` (the scope). `admin` and `metrics_reader` take no `streams` |
| `expires_at` | No | Expiry time, as a quoted RFC 3339 string with a time zone offset |
| `sources` | No | The source identifiers that this token can use. Then each `_json` request must have the header `X-Amberlog-Source` with one of these values, and each element of a `_sent` request must have one of them as `source`. Otherwise the response is 403 |

The top level can have only `format_version` (always `1`), `tokens` and `idp_grants` (section 3.3). One mistake makes the whole file invalid, also an unknown key or an unknown role.

### 2.3 Turn it on

1. Make the file readable only by the user that runs Amberlog.
2. Set the path in the configuration of Amberlog:

   ```toml
   [auth]
   authz_file = "/etc/amberlog/authz.toml"
   ```

3. Restart Amberlog. If the file is not valid, Amberlog exits with exit code 2 and names the file on stderr.
4. Send one request with each token, and check that it can do its job.

When the file has an `admin` entry that you tested, remove `auth.token` from the configuration. At least one of `auth.token` and `auth.authz_file` must be configured.

### 2.4 Change the file while Amberlog runs

Amberlog reads the file again every 60 seconds. A valid change applies to new requests within 70 seconds. You do not need to restart.

If the new content is not valid, or the file is missing, Amberlog continues with the last valid content, writes one `authz_reload_failed` log event, and adds 1 to `amberlog_authz_reload_failures_total` at each read.

Replace the file in one step, so that Amberlog never reads a half-written file: write the new content to a temporary file in the same directory, and then rename it with `mv`.

**To replace a token without interruption:**

1. Generate a new token.
2. Add its hash to `hashes` of the same entry. Keep the old hash. Replace the file.
3. Wait 70 seconds. Now both tokens work.
4. Change the program to the new token, and check that it works.
5. Remove the old hash, and replace the file again.

**To revoke a token**, remove its hash, or the whole entry. After at most 70 seconds, requests with it get 401. To revoke `auth.token`, change the configuration and restart.

### 2.5 Which role for which program

| Program | Role | Notes |
|---|---|---|
| Collector (Vector, Fluent Bit) | `writer` | One token for each collector or group of collectors. With `sources`, a collector cannot write under the name of another one |
| Prometheus | `metrics_reader` | The metrics show the names of all datasets. Give this token only to the monitoring system |
| External engine that uses the catalog | `catalog_reader` | It also needs a storage credential (section 4) |
| Script or report that searches | `querier` | |
| Auditor who looks only at the ledger and reconciliation | `governance_viewer` | |

The read-only catalog process (`amberlog catalog`) reads its own `auth.authz_file`. The same token can have different grants in the two processes.

## 3. Single sign-on with OIDC

Amberlog checks the access tokens that your identity platform issues, and maps the groups in them to roles. If you also configure a client, people can log in to the search UI. Amberlog has no local accounts and no single logout. SAML 2.0 and LDAP connect through an identity proxy that converts them to OIDC, such as Keycloak or Dex.

### 3.1 What the identity platform must provide

- `<issuer>/.well-known/openid-configuration` over HTTPS. The `issuer` in it must be exactly the same text as `auth.oidc.issuer`. `jwks_uri` and `token_endpoint` must also be `https://`.
- Access tokens that are JWTs, signed with one of `RS256`, `RS384`, `RS512`, `PS256`, `PS384`, `PS512`, `ES256`, `ES384`.
- In the token: `aud` contains `auth.oidc.audience`; `exp`; a subject (`sub` by default); and the groups as an array of strings (`groups` by default).

Amberlog must be able to connect to the identity platform directly. It does not use the proxy environment variables (`HTTPS_PROXY` and others) for this connection.

**Use a short token lifetime, 5 to 15 minutes.** Amberlog does not ask the identity platform whether a token was revoked. When you disable a person there, that person keeps access until the token expires.

### 3.2 Configuration keys

```toml
[auth]
authz_file = "/etc/amberlog/authz.toml"

[auth.oidc]
issuer = "https://keycloak.example.com/realms/acme"
audience = "amberlog"
# For login in the search UI:
client_id = "amberlog-ui"
```

Give the client secret with the environment variable `AMBERLOG_AUTH__OIDC__CLIENT_SECRET`, or write it as `client_secret` in a configuration file that only the user that runs Amberlog can read. All keys are in the [Configuration reference](configuration.md#auth). They are read only at startup.

### 3.3 Map groups to roles

Add `[[idp_grants]]` entries to the authorization file. Each entry has `grants` and exactly one of `group`, `subject` and `client_id`:

```toml
# People in the group sec can search the datasets that start with audit_
[[idp_grants]]
group = "sec"
grants = [{ role = "querier", streams = ["audit_*"] }]

# One person, by the subject in the token
[[idp_grants]]
subject = "f3a1c2d4-0000-4000-8000-000000000001"
grants = [{ role = "governance_viewer", streams = ["*"] }]

# A program that gets its token with the client-credentials flow
[[idp_grants]]
client_id = "batch-loader"
grants = [{ role = "writer", streams = ["app_*"] }]
```

- A person gets the grants of all entries that match.
- A person with a valid token but no matching entry is logged in, but gets 403 everywhere.
- `client_id` is compared with the claim `client_id` of the token, or with `azp` when there is no `client_id`.

### 3.4 Login in the search UI

When `issuer`, `client_id` and `client_secret` are configured, the UI shows 登录 (Log in) next to the token box. In the identity platform:

1. Create a confidential client with the authorization-code flow. It must accept HTTP Basic client authentication (`client_secret_basic`).
2. Register the redirect address `https://<address of Amberlog in the browser>/ui/callback`. Behind a reverse proxy, use the outside address of the proxy.
3. Make sure that the access tokens for this client meet section 3.1.

The access token stays in the current browser tab, not in a cookie. When it expires, the UI logs in again by itself. The token box still works, so you can also enter a service token.

Behind a reverse proxy, serve Amberlog at the root path, not at a subpath such as `/amberlog/`. The login does not work at a subpath.

### 3.5 Example: Keycloak

The steps below were tested with a pre-release build of 0.2.0: login, group mapping, login again after expiry, and a query from a script.

1. In the realm `acme`, create the client `amberlog-ui`. Turn on client authentication and the standard flow.
2. Add `https://amberlog.example.com/ui/callback` to the valid redirect URIs.
3. In the dedicated client scope of this client, add an audience mapper that adds the custom audience `amberlog` to the access token.
4. In the same scope, add a group membership mapper with the claim name `groups`, added to the access token. If "Full group path" is on, the groups look like `/sec`, otherwise like `sec`. Write `group` in the same form.
5. Give Keycloak a fixed outside host name (`KC_HOSTNAME`), so that the browser and Amberlog see the same `issuer`.
6. Get the exact value for `auth.oidc.issuer`:

   ```sh
   curl -sS https://keycloak.example.com/realms/acme/.well-known/openid-configuration | jq -r .issuer
   ```

7. If an internal CA issued the certificate of Keycloak, set `auth.oidc.ca_file`.

### 3.6 Example: Microsoft Entra ID

This example was not tested. For the settings on the Entra ID side, the Microsoft documentation applies.

1. Register an application for Amberlog. Add `https://amberlog.example.com/ui/callback` as a redirect URI of the type Web, and create a client secret.
2. Under "Expose an API", set the application ID URI and define a scope, for example `access_as_user`.
3. In the manifest, set the access token version to 2.
4. Add the groups claim to the access token. The values are the object IDs of the groups.

```toml
[auth.oidc]
issuer = "https://login.microsoftonline.com/<tenant ID>/v2.0"
audience = "<application (client) ID>"
subject_claim = "oid"
client_id = "<application (client) ID>"
scope = "openid api://<application (client) ID>/access_as_user"
```

- Write the tenant ID, not a domain name and not `common`.
- With only `openid` in `scope`, the token is not issued for Amberlog, and the login gets 401.
- For a person in very many groups, Entra ID leaves the group list out of the token. Amberlog then finds no groups, and the person gets 403. Send only the groups that are assigned to the application.

### 3.7 When the identity platform is not available

Amberlog starts and stays ready. It tries again every 30 seconds until it has the public keys. Until then, identity-platform tokens get 401. `auth.token` and service tokens continue to work. Amberlog writes one `oidc_unavailable` log event, and adds 1 to `amberlog_oidc_fetch_failures_total` at each failure.

Keep one `admin` service token in a safe place for this case.

## 4. Direct reads are outside this authorization

External engines read the cold-tier tables in object storage directly. **Only the storage credential decides what they can read. The roles in this document do not.** A `catalog_reader` scope limits which tables an engine can find, not which files it can read. Direct reads also leave no access events in the log of Amberlog; use the access log of the object storage.

To limit an engine to some datasets, limit its storage credential to the prefixes of these tables, `<storage.prefix>/_iceberg/default/<stream>/`. A policy for MinIO that allows only the dataset `app` in the bucket `logs`:

```json
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow", "Action": ["s3:GetObject"],
   "Resource": ["arn:aws:s3:::logs/amberlog/_iceberg/default/app/*"]},
  {"Effect": "Allow", "Action": ["s3:ListBucket"],
   "Resource": ["arn:aws:s3:::logs"],
   "Condition": {"StringLike": {"s3:prefix": ["amberlog/_iceberg/default/app", "amberlog/_iceberg/default/app/*"]}}},
  {"Effect": "Allow", "Action": ["s3:GetBucketLocation"],
   "Resource": ["arn:aws:s3:::logs"]}
]}
```

- Write `app/*`, not `app*`. The second form also allows `apple`.
- Such a credential cannot list `_iceberg/` itself, so an engine that looks for tables there fails. Point the engine at the table directory, or let it find the table through the catalog.
- With SSE-KMS, the credential also needs decrypt permission for the key.
- `amberlog retire` and `amberlog evidence` also use only the storage credential, not the authorization file.

For how to create the user and attach the policy, see section 7.1 of the [Installation and deployment guide](install.md).

## 5. Who accessed what

Amberlog writes two log events. `log.level` does not filter them:

| Event | `level` | When |
|---|---|---|
| `access` | `info` | A request was answered. `log.access` sets for which endpoints: `reads` (the default) for search, field lists and the catalog; `all` also for ingestion and `/metrics`; `none` for no endpoint |
| `access_denied` | `warn` | A request got 403. Always written |

Both have the fields `principal` (`token:auth.token`, `token:<name>` or `oidc:<subject>`), `principal_name` (the user name from the identity platform, or null), `roles`, `endpoint`, `method`, `dataset`, `status` and `request_id`. They do not contain tokens, SQL or the address of the client. For the address of the client, use the access log of the reverse proxy and compare `x-request-id`.

Requests that get 401 are not logged one by one. They are counted in `amberlog_auth_denied_total{status="401"}`.

## 6. Not available

- An HTTP interface or a UI page to manage tokens and roles. Edit the authorization file.
- Your own roles.
- Several organizations in one process. Deploy one Amberlog for each organization.
- Revoking an identity-platform token before it expires.
- Inbound mutual TLS.
