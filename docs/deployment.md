# Deploy Temporal MCP

Temporal MCP is a self-hosted gateway between MCP clients and the
Temporal namespaces named in its configuration. This guide explains the
infrastructure and security decisions required to run it. For individual YAML
fields, see the [config reference](config.md).

> [!CAUTION]
>
> This project is under active development and evolving quickly. It is not ready
> for production use.

## Deployment modes

| Mode | Who it serves | User authentication | Where Temporal credentials live | Use it for |
| --- | --- | --- | --- | --- |
| stdio | One developer | The local operating-system session | On the developer's machine | Individual evaluation and local development |
| Centrally hosted HTTPS | A team or an entire organization | OIDC access tokens from the organization's identity provider | On the server host, or none with token exchange | A centrally managed internal deployment |

Use stdio for an individual evaluation. For a centrally hosted deployment,
configure OIDC authentication and, without token exchange, authorization, and
expose the MCP endpoint only over HTTPS through the organization's approved
internal access path. Do not expose plain HTTP on the network.

Follow your coding agent's instructions for adding an MCP server. For a
centrally hosted deployment, add the HTTPS URL ending in `/mcp` and sign in. For
stdio, configure the agent to launch `temporal-mcp --stdio --config <path>`.

## Authentication

Users do not connect directly to Temporal and do not need its API key or mTLS
private key. The MCP server terminates the user connection, authorizes the tool
call, and makes the corresponding Temporal request with a target credential it
holds. With [token exchange](identity-and-access.md#token-exchange), it instead
makes the request with a Temporal token it gets for the user from the identity
provider, and Temporal authorizes the call.

```mermaid
sequenceDiagram
    participant User as User in an MCP client
    participant IdP as Organization identity provider
    participant MCP as Temporal MCP
    participant Temporal as Temporal namespace

    User->>IdP: Sign in and request an access token
    IdP-->>User: Issue access token
    User->>MCP: Start MCP interaction with access token
    MCP->>Temporal: Call using API key, mTLS certificate or exchanged Temporal token
    Temporal-->>MCP: Return Temporal data
    MCP-->>User: Return MCP result
```

These are separate trust relationships:

1. The identity provider authenticates a user to Temporal MCP.
2. A target API key or mTLS certificate authenticates
   Temporal MCP to Temporal, or, with token exchange, the user's Temporal token
   authenticates the user to Temporal.

## Central deployment

1. **[Install Temporal MCP](../README.md#install).** Download the release for the
   server host, or build it from source. Run it on an internal host that can
   reach the Temporal namespaces and the identity provider. MCP clients,
   typically running on employee laptops, must be able to reach its HTTPS
   endpoint.
2. **Expose the MCP endpoint over HTTPS.** Choose an internal hostname and
   configure TLS in Temporal MCP or an approved colocated proxy. Do not expose
   plain HTTP on the network. A load balancer's health check can use
   `/healthz`, which answers 200 without a token.
3. **Add the Temporal targets.** For each namespace, configure its address,
   namespace name and, unless the server uses
   [token exchange](identity-and-access.md#token-exchange), its API key or mTLS
   certificate. Keep file-backed credentials
   in protected paths on the host and use least-privileged credentials. For
   Temporal Cloud, prefer an API key from a read-only service account when API
   keys are available; use mTLS when the namespace does not accept API keys. A
   target needs a credential with Write instead when its `workflows` has a
   workflow type that is also in the `workflows` of a profile for that target.
4. **Configure sign-in and access.** Add the identity provider's issuer and the
   audience for Temporal MCP. Register the canonical MCP URL as the API resource
   in the identity provider and expose a scope for it. In the MCP config, set
   `auth.resource` to the same URL, require the same scope with
   `auth.required_scopes`, and either map the chosen existing group claim to a
   profile or set up [token exchange](identity-and-access.md#token-exchange).
   See [Identity and access](identity-and-access.md).
5. **Configure payload access.** Use `passthrough` to return payloads as Temporal
   stores them, `decode` with a codec server to return codec-encrypted payloads,
   or `omit` when payload contents should not be returned. A target whose
   payloads are encrypted needs a codec server even without `decode`, or the
   input of runs that agents start is stored unencrypted.
6. **Create the config and start the server.** The
   [centrally hosted OIDC and mTLS
   example](../examples/http-oidc-mtls-config.yaml) shows the complete YAML, and
   the [token exchange example](../examples/http-token-exchange-config.yaml)
   shows it with token exchange.
   Start it with `temporal-mcp --config <path>` and capture the audit records and
   error logs.
7. **Test from an MCP client.** Sign in as a user with the intended access, then
   call `list_available_targets`, `check_connection`, and one read tool.
8. **Verify access.** Confirm that users see the tools and targets assigned to
   their profiles or, with token exchange, that Temporal allows each user only
   what their own permissions give, and review the resulting audit records.

## Kubernetes

The Helm chart attached to each release runs the server on Kubernetes. These
steps replace Central deployment steps 1, 2 and 6, and its steps 7 and 8 then
test and verify the deployment.

1. **Create the Secrets.** Store the targets' API keys or client certificates,
   or, with token exchange, the `auth.token_exchange` private key, in Kubernetes
   Secrets, and the `listen_tls` certificate and key when the server terminates
   TLS itself.
2. **Create the config.** Start from the
   [API-key example](../examples/http-auth-config.yaml), or the
   [token exchange example](../examples/http-token-exchange-config.yaml) with
   token exchange, and configure the targets, sign-in and payloads as Central
   deployment steps 3 to 5 describe.
3. **Write the values file.** It maps the Secrets to the environment variables
   and files that the config names, as
   [examples/helm-values.yaml](../examples/helm-values.yaml) does for the
   API-key example. `helm show values` on the chart lists every other setting.
4. **Install the chart.** Pass it the values file and the config:

   ```sh
   helm install temporal-mcp https://github.com/temporalio/temporal-mcp/releases/download/v<version>/temporal-mcp-<version>.tgz -f values.yaml --set-file config=<path>
   ```

   `kubectl logs` shows the audit records and error logs.
5. **Expose the MCP endpoint over HTTPS.** By default, the chart creates a
   ClusterIP Service on the port of the config's `listen` address. Reach it
   over HTTPS through the cluster's approved internal path, such as an internal
   load balancer (set `service.type` and `service.annotations`) or the
   cluster's ingress. Do not expose plain HTTP on the network. A load balancer
   or ingress health check can use `/healthz`, which answers 200 without a
   token.
6. **Change the config.** Run `helm upgrade` with the same arguments and the
   edited file. The pods restart with it. With `watchConfig: true` in the
   values file, they instead reload it with
   [`--watch-config`](config.md#--watch-config) once Kubernetes updates the
   config they see, which can take a minute or more, and restart only when
   `listen`, `listen_tls`, `auth`, `audit_log_file` or `error_log_file`
   changes. A pod keeps the environment it started with, so a config that
   reads a new `env` secret, for example a key added to a Secret that
   `envFrom` maps, takes effect only once the pods restart, such as with
   `kubectl rollout restart deployment/temporal-mcp`. With `watchConfig`, mount
   Secrets with `volumes` and `volumeMounts` and read them with `file` secrets
   instead, and update a Secret before the config that reads it. Changing only
   a workflow file that the config names neither restarts the pods nor reloads
   their config, so run `kubectl rollout restart deployment/temporal-mcp` to
   load the new file.

## Access

Every successful Temporal call must pass all of these controls:

1. **The server's tool surface.** The server exposes a bounded set of
   operations rather than arbitrary Temporal gRPC calls. Each one only reads,
   except `start_workflow`, which starts runs only of the workflow types in the
   target's `workflows`, each on its declared task queue, and never terminates
   one. The server offers `start_workflow` only when the config sets
   [`allow_writes: true`](config.md#allow_writes).
2. **The caller's MCP profile.** Without
   [token exchange](identity-and-access.md#token-exchange), authorization
   profiles grant specific tools on specific configured targets. Only a profile
   that lists `start_workflow` and sets its own `allow_writes: true` grants it,
   and only for the workflow types in the profile's `workflows`. A valid token
   that matches no rule receives no tools or targets.
3. **The target credential.** Temporal accepts only the operations and
   namespaces allowed to the API key or mTLS identity used for that target, or,
   with token exchange, to the user.
4. **The configured target boundary.** Tool calls cannot supply a different
   endpoint or use a configured target to cross into another namespace.

The identity provider supplies group membership in the access token. Without
token exchange, the MCP YAML decides what that group can use inside this
server. There is no MCP administration UI: changing the mapping means changing
the server configuration and restarting the process, or having it reload the
configuration with [`--watch-config`](config.md#--watch-config).

## Changes

The server loads its overall configuration at startup, including the workflow
files that targets name. Changes to targets, workflow files, identity provider
settings, profiles, or rules require a restart. With
[`--watch-config`](config.md#--watch-config), the server instead reloads the
configuration when the config file changes or it gets SIGHUP, so only changes
to `listen`, `listen_tls`, the identity provider settings in `auth`,
`audit_log_file` and `error_log_file`, or a new `env` secret, require a
restart. The server does not watch the workflow files, so with
`--watch-config`, send it SIGHUP after changing only a workflow file.

File-backed target secrets are read on use, and TLS certificates are loaded for
new connections, so those files can be rotated without changing the YAML. The
new credentials must be accepted by the other system before the old connection
or credential stops working. Environment-backed secrets are read at startup and
require a restart to change.

## Troubleshooting

- **Identity-provider metadata or signing keys are unavailable:** the request
  receives a 500 response. Check network access from the server to the identity
  provider and review the server log.
- **The request receives 401 Unauthorized:** check token acquisition, token type,
  issuer, audience, and expiration. The response is intentionally generic; for
  an invalid token, the server log records the detailed reason. A 401 with no
  log line means the request carried no bearer token.
- **The request receives 403 Forbidden with `insufficient_scope`:** the token
  is valid but lacks a required scope; the server log names the missing scope.
  Check that the MCP client requests the scope and that each
  `auth.required_scopes` entry appears, with exact case, in the `scope` or `scp`
  claim of a decoded access token.
- **The token is accepted but the user sees no tools:** inspect the actual
  access-token claims and compare them exactly, including case, with the
  authorization rules.
- **A tool is visible but a target is not:** confirm that the matched profile
  grants that tool on that target's configured name.
- **`check_connection` fails:** check network reachability, the target address
  and namespace, and the server-held API key or mTLS certificate or, with token
  exchange, the user's own Temporal permissions. Without token exchange, user
  SSO does not authenticate this hop.
- **Certificate rotation appears ineffective:** existing connections may still
  use the old certificate; ensure the remote service accepts the new one and
  establish a new connection.

## Verification

- The process starts with the intended config and can read every referenced
  certificate, key, and secret file.
- The HTTPS certificate is valid for the MCP hostname.
- The protected-resource metadata advertises the intended resource and
  authorization server.
- An MCP client obtains an **access token**, not an ID token, whose `iss` and
  `aud` match the server config.
- Without token exchange, users with different claims see exactly the intended
  tools and targets.
- `check_connection` succeeds for every target a user is allowed to see or, with
  token exchange, has Temporal permissions on.
- Audit records identify the token issuer, subject, tool, target, and outcome.
- Payloads are omitted, passed through, or decoded as intended.
