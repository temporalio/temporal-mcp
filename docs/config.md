# Config reference

`temporal-mcp` reads its config from one YAML file, passed with `--config`, which configures the Temporal namespaces that agents can use and what they can do there. The server rejects any key it doesn't know, so a misspelled setting stops it from starting rather than being ignored. By default, in HTTP mode, the server serves MCP over HTTP or HTTPS to many users, who can sign in through your identity provider. With `--stdio`, it serves only the agent that launches it, such as a developer's coding agent. [`examples/`](../examples) has a working config for each mode.

You may *instead* choose to have a top-level `token_exchange` section, which configures users to sign in through Temporal Cloud (This would replace the `targets`, `auth` and `authorization` sections). Read more about its advantages in the [token exchange config reference](token-exchange-config.md).

## Config file layout

```yaml
targets:
  - name: <string>
    [ aliases: [ <string>, ... ] ]
    description: <string>
    address: <host:port>
    [ tls_server_name: <string> ]
    namespace: <string>
    [ api_key: <secret> ]
    [ tls:
        cert_file: <filename>
        key_file: <filename> ]
    [ payload_handling: <string> | default = omit ]
    [ codec: <string> ]
    [ workflows:
        - type: <string>
          task_queue: <string>
          [ description: <string> ]
          [ input_schema: [ <json_schema>, ... ] ]
        # Or a YAML file with the fields above.
        - file: <filename> ]

[ codecs:
    <string>:
      endpoint: <url>
      [ allow_plain_http: <boolean> | default = false ]
      [ authorization_header: <secret> ]
      # HTTP mode only.
      [ passthrough_headers:
          - name: <string>
            [ send_as: <string> | default = name ] ] ]

[ audit_log_file: <filename> ]
[ error_log_file: <filename> ]
[ shutdown_timeout: <duration> | default = 8s ]

[ allow_writes: <boolean> | default = false ]

# HTTP mode only.
listen: <host:port>

# HTTP mode only.
[ listen_tls:
    cert_file: <filename>
    key_file: <filename> ]

# HTTP mode only.
[ auth:
    resource: <url>
    issuer: <url>
    audience: <string>
    required_scopes: [ <string>, ... ]
    [ scopes_supported: [ <string>, ... ] | default = required_scopes ]
    [ authorization_server: <url> | default = issuer ] ]

# HTTP mode only. Required with auth, not allowed without it.
[ authorization:
    profiles:
      <string>:
        [ tools: [ <string>, ... ] | default = every read-only tool not in tools_deny ]
        [ tools_deny: [ <string>, ... ] ]
        targets: [ <string>, ... ]
        [ workflows: [ <string>, ... ] ]
        [ allow_writes: <boolean> | default = false ]
    rules:
      - claim_name: <string>
        claim_value: <string>
        profile: <string> ]
```

A value in `< >` is a placeholder for a value of that type, described under [Types](#types). A field in `[ ]` is optional, and `| default = x` is its value when you leave it out. When the brackets enclose a whole section, the section is optional, and the fields inside it without brackets are required when it's there. `[ <string>, ... ]` is a list, a list of maps shows one entry to repeat as needed, and a `<string>:` key is a name you choose. Sections without a comment work in both modes.

## `targets`

Required, with at least one target. Each target is a Temporal namespace that agents can use, and agents name a target in each tool call.

- `name` (string, required): The name that agents and authorization profiles use for the target. Names must be unique and are case-sensitive, so `prod` and `Prod` are two targets.
- `aliases` (list of strings, optional): Other names agents may use for the target, matched ignoring case. No alias may equal another alias or any target's name, ignoring case.
- `description` (string, required): What the target is, shown to agents so they can pick the right one.
- `address` (host:port, required): The namespace's gRPC endpoint, such as `payments-prod.a1b2c.tmprl.cloud:7233` or `localhost:7233`.
- `tls_server_name` (string, optional): The host name the target's certificate must match, in place of the `address` host, like the CLI's `--tls-server-name`. Use it to reach Temporal Cloud through a private endpoint without private DNS, such as AWS PrivateLink. Set `address` to the endpoint, such as `vpce-0a1b2c.vpce-svc-3d4e5f.us-east-1.vpce.amazonaws.com:7233`, and `tls_server_name` to the namespace's own host, such as `payments-prod.a1b2c.tmprl.cloud`. It needs `api_key` or `tls`.
- `namespace` (string, required): The namespace, such as `payments-prod.a1b2c` or `default`.
- `api_key` (secret, optional): Where to read the API key the server connects with.
- `tls` (optional): A client certificate the server connects with instead of an API key, for namespaces that use mTLS.
  - `cert_file` (filename, required): A PEM certificate chain, leaf first.
  - `key_file` (filename, required): The certificate's PEM private key.
- `payload_handling` (string, default `omit`): How tool responses show the target's payloads, one of `omit`, `passthrough` or `decode`, described under [Payloads and `codecs`](#payloads-and-codecs).
- `codec` (string, required with `payload_handling: decode`): The name of the target's codec server in `codecs`. It also encodes the input of the workflows that agents start, whatever the `payload_handling`, so a target whose payloads are encrypted needs a `codec` even without `decode`, or that input is stored unencrypted.
- `workflows` (list, optional): The workflows that agents may start on the target with `start_workflow`, which starts no others. Agents can start them only with [`allow_writes: true`](#allow_writes), and with `authorization`, only those their profiles give.
  - `type` (string, required): The workflow type, such as `OrderBackfillWorkflow`, unique within the target.
  - `task_queue` (string, required): The task queue the workflow's runs start on.
  - `description` (string, optional): What the workflow does, shown to agents.
  - `input_schema` (list of JSON Schemas, optional): A JSON Schema for each of the workflow's arguments, in order, shown to agents so they can write the input. It's guidance only, and the server doesn't check the input against it.

  An entry can instead be just `file: <filename>`, a YAML or JSON file with the fields above, so that a script can write each workflow to its own file. The server reads these files at startup, and again on each [`--watch-config`](#--watch-config) reload.

With an `api_key` or `tls`, the server connects to the target over TLS, and the Temporal server's certificate must chain to a [trusted CA](#trusted-cas). With neither, it connects in plaintext with no credentials, as for a local dev server. The server picks up a renewed `tls` certificate without a restart, the next time it connects to the target.

For a Temporal Cloud target with an `api_key`, the server also needs to reach `saas-api.tmprl.cloud:443`, so that agents can list the namespace's custom search attributes. With `tls`, agents see only its built-in search attributes.

Give the server a credential with read access to the namespace, and write access only where agents may start workflows, so that Temporal also enforces what the server allows. On Temporal Cloud, client certificates can't be limited to reading, so where a namespace accepts API keys, use an [API key](https://docs.temporal.io/cloud/api-keys) of a [service account](https://docs.temporal.io/cloud/manage-access/service-accounts) created for the server, either a [namespace-scoped](https://docs.temporal.io/cloud/manage-access/service-accounts#scoped) one with the [Read permission](https://docs.temporal.io/cloud/manage-access/permissions-reference#namespace-level-permissions), or one with the Read-Only account role and Read on the namespace, with Write instead of Read where agents may start workflows. Read covers every tool except `start_workflow`. Don't use the **Generate API Key** button on a namespace's page, which issues a key for a service account that has Admin on the namespace by default and that other clients, such as workers, may share. A namespace that accepts only client certificates has no read-only option until you turn on API keys for it.

## Payloads and `codecs`

Payloads are your application's data in Temporal, such as workflow inputs and results, memos, heartbeat details and failure details. Each target's `payload_handling` says how tool responses show them:

- `omit` leaves out each payload's data and shows only its encoding and size, so agents can tell what's there without reading it. It hides only payloads, so agents still see failure messages, stack traces, termination reasons and search attribute values.
- `passthrough` shows payloads as Temporal stores them. Agents see JSON payloads, such as those from the SDKs' default data converter, as JSON, and other payloads in base64, which they can't read if your application encrypts or compresses them.
- `decode` has the target's codec server decode payloads, then shows them as `passthrough` does. If the request to the codec server fails, or it returns invalid JSON, those payloads are left out just like with `omit`, and the server logs why.

A codec server is the HTTP service that encodes and decodes payloads for the Temporal UI and CLI, and `temporal-mcp` works with the same one. `codecs` maps a name of your choosing, which targets give in their `codec`, to a codec server:

- `endpoint` (url, required): The codec server's URL without the `/decode` or `/encode` path, the same value as the CLI's `--codec-endpoint`, such as `https://codec.example.com/{namespace}`, where `{namespace}` stands for each target's `namespace`. It needs to be an `https` URL unless the codec server runs on `localhost` or a loopback IP address, or you've set `allow_plain_http`. The server also doesn't follow redirects, so use the codec server's final URL. Its certificate must chain to a [trusted CA](#trusted-cas).
- `allow_plain_http` (boolean, default `false`): Allows an `http` endpoint on any host. Payloads and headers then cross the network unencrypted, so set it only when something else, such as a service mesh, encrypts the traffic.
- `authorization_header` (secret, optional): Where to read the whole `Authorization` header value that the server sends the codec server, such as `Bearer abc`, like the CLI's `--codec-auth`. The codec server must accept it from `temporal-mcp`, which can't pass on a user's Temporal Cloud login the way the Temporal UI does.
- `passthrough_headers` (list, optional, HTTP mode only): Headers that the server copies from each tool call's HTTP request onto its requests to the codec server, such as one that identifies the user. The server doesn't check them, so if the codec server trusts a header to identify the user, put a reverse proxy in front of `temporal-mcp` that sets the header and drops any copy the agent sends. The server never passes on the agent's `Authorization` header, and never logs these headers' values.
  - `name` (string, required): The header's name on the tool call's request.
  - `send_as` (string, default `name`): The header's name on requests to the codec server.

Agents can check the connection to a target's codec server with `check_connection`.

## `listen` and `listen_tls`

These say where the server serves MCP in HTTP mode, and aren't allowed with `--stdio`.

- `listen` (host:port, required): The address the server listens on, serving MCP at `/mcp`. Without `auth`, anyone who can reach the port can use every tool on every target, so the host must be a loopback IP address, such as `127.0.0.1` or `::1`, and the server answers only requests addressed to a loopback host. With `auth`, any address works, such as `0.0.0.0:8443`.
- `listen_tls` (optional): The certificate to serve HTTPS with. Without it, the server serves plain HTTP, for running behind a reverse proxy or load balancer that terminates TLS.
  - `cert_file` (filename, required): A PEM certificate chain, leaf first.
  - `key_file` (filename, required): The certificate's PEM private key.

A renewed `listen_tls` certificate takes effect without a restart. For load balancer health checks, `GET /healthz` answers 200 without a token.

## `auth`

Optional, HTTP mode only. With `auth`, every request to `/mcp` needs an access token from your identity provider, and agents learn from the server where to sign users in. The server accepts tokens from one identity provider, so to accept tokens from two, run two servers with different `resource` URLs. A config with `auth` also needs an [`authorization`](#authorization) section, which decides what each user can do. The [identity and access guide](identity-and-access.md) covers setting up your provider.

The provider must issue access tokens as JWTs rather than opaque strings, signed with RS256, RS384, RS512, PS256, PS384, PS512, ES256, ES384, ES512 or EdDSA, with `exp` and `sub` claims. Copy `issuer`, `audience` and `required_scopes` from a decoded access token for this server.

- `resource` (url, required): The URL at which agents reach this server's MCP endpoint, such as `https://temporal-mcp.example.com/mcp`. Agents send it when they sign users in, so register it with your provider as the API's identifier where the provider allows it.
- `issuer` (url, required): Your provider's issuer, exactly as in the `iss` claim of its tokens, including any trailing slash. The server must be able to reach the issuer's OpenID Connect discovery document and signing keys.
- `audience` (string, required): A value the token's `aud` claim must contain. It must identify this server as an API, such as its resource URL or API identifier, and never the client app that users sign in with, or the ID tokens issued to that app would pass too.
- `required_scopes` (list of strings, required): The scopes every access token must carry in its `scope` or `scp` claim, matched exactly. Use the scope you gave this server's API, never one that every token carries, such as `openid`.
- `scopes_supported` (list of strings, default `required_scopes`): The scopes agents request when they sign users in. Set it only when agents request a scope under a different name than tokens carry, as with Microsoft Entra ID, where agents request `api://<app-id>/Temporal.Read`, which goes here, and tokens carry `Temporal.Read`, which goes in `required_scopes`. With some providers, these scopes also decide the token's `aud`.
- `authorization_server` (url, default `issuer`): Where agents sign users in. Set it only when that's a URL other than `issuer`. Tokens must still carry `issuer` in their `iss` claim.

These URLs must be `https`, except on `localhost` or a loopback IP address.

Besides `/mcp`, the server serves the document that tells agents where to sign in, at `/.well-known/oauth-protected-resource` followed by the path of `resource`, such as `/.well-known/oauth-protected-resource/mcp`. A reverse proxy in front of the server must pass that path on too.

Each user's agent also needs a client to sign in with. If the agent and your provider both support dynamic client registration or client ID metadata documents, the agent sets one up itself. Otherwise, you need to register a public client (one with no secret) that uses PKCE, and have users enter its client ID in their agent. Make sure the client's redirect URI matches the one your agent uses, and if that's a loopback URL, allow any port on it, since most agents pick a random port each time.

## `authorization`

Required with `auth`, and not allowed without it, since its rules match claims in the access tokens that `auth` checks. It decides which tools each user can use on which targets, and which workflows they can start. Without it, every caller can use every read-only tool on every target. [`examples/http-auth-config.yaml`](../examples/http-auth-config.yaml) shows a complete section.

- `profiles` (map from a profile name to a profile, required): Each profile gives its tools on each of its targets.
  - `tools` (list of strings, default every read-only tool not in `tools_deny`): The tools the profile gives, out of `list_available_targets`, `check_connection`, `get_workflows`, `get_workflow_history`, `get_workflow_history_summary`, `get_task_queues`, `search_workflows`, `count_workflows`, `list_search_attributes` and `start_workflow`. Without `tools`, the profile also gives the read-only tools that later versions of the server add, while with it, a new tool stays unavailable until you list it.
  - `tools_deny` (list of strings, optional): Read-only tools to leave out, for a profile without `tools`.
  - `targets` (list of strings, required): The targets the profile gives its tools on, each by its `name`, not an alias.
  - `workflows` (list of strings, required with `start_workflow`): The workflow types the profile lets users start, each on every one of the profile's targets that has it in its `workflows`.
  - `allow_writes` (boolean, default `false`): Lets the profile give `start_workflow`, while the top-level [`allow_writes`](#allow_writes) is also `true`.
- `rules` (list, required): Which users get which profile.
  - `claim_name` (string, required): The name of a top-level claim, exactly as in a decoded access token, such as `groups`, `cognito:groups` or `https://example.com/roles`.
  - `claim_value` (string, required): The value the claim must equal, or contain if it's a list. Quote a number or boolean, such as `"42"`, since rules match only strings. A `scope` or `scp` claim counts as a list of its space-separated scopes, so each scope needs its own rule.
  - `profile` (string, required): The name of a profile in `profiles`.

Matching is exact and case-sensitive, and a user gets the profile of every rule they match. Profiles combine per target, so a profile that gives `get_workflows` on one target and another that gives `check_connection` on a second don't give `get_workflows` on the second. Agents see only the tools and targets their user can use, and a user who matches no rule can still sign in but can use nothing.

`start_workflow` is the only tool that writes. A profile gives it only when it lists it in `tools`, sets `workflows` and has its own `allow_writes: true`, and only while the top-level `allow_writes` is `true`. It comes with `list_startable_workflows`, which shows agents the workflows they can start.

Rules should match only claims that users and their agents can't set, such as the groups or roles your identity provider assigns. A rule on a claim users can choose, such as `email`, lets them pick their own profile, and a scope says what the client was granted rather than who the user is. Copy `claim_name` and `claim_value` from a real user's decoded access token, since your provider's console may show display names, or claims the token doesn't carry.

## `allow_writes`

Optional, default `false`. Unless it's `true`, the server is read-only, and agents don't see `start_workflow` at all. With `allow_writes: true` and no `authorization`, every caller can start the workflows in each target's `workflows`. With `authorization`, users can start only the workflow types their profiles give, as described under [`authorization`](#authorization). Either way, the target's credential needs write access too (see [`targets`](#targets)). Runs that agents start record `temporal-mcp` as their identity, followed by a colon and the user's `sub` claim when users sign in.

To turn writes off on a server with `authorization`, set `allow_writes` to `false` or remove it. Profiles can keep their write settings, which the server ignores until you turn writes back on. With [`--watch-config`](#--watch-config), this takes effect without a restart.

## `audit_log_file` and `error_log_file`

Optional. The server writes an audit record, one line of JSON, for each tool call, including calls it denies but not requests whose access token it rejects. Its logs say why it rejected a token or why a call failed. These settings send both to files.

- `audit_log_file` (filename, optional): The file to append audit records to. Without it, they go to stdout, or to stderr with `--stdio`.
- `error_log_file` (filename, optional): The file to append logs to. Without it, they go to stderr. The `listening on` line and any error that stops the server still go to stderr.

The server creates each file with mode 0600 if it doesn't exist. It opens each file once, at startup, so rotate them with logrotate's `copytruncate`, or restart the server after rotating them. Otherwise, it keeps writing to the renamed file, and those records are lost once that file is deleted.

## `shutdown_timeout`

Optional, default `8s`. On SIGINT or SIGTERM, or when stdin closes with `--stdio`, the server waits this long for tool calls in progress to finish, then cancels the rest and gives them another second to write their audit records. Set it at least a second shorter than the time your platform allows before SIGKILL. [Shutdown](../README.md#shutdown) describes what agents see.

## `--stdio` mode

With `--stdio`, the config has `targets` and optionally `codecs`, `allow_writes`, `audit_log_file`, `error_log_file` and `shutdown_timeout`. `listen`, `listen_tls`, `auth`, `authorization`, a codec's `passthrough_headers` and `token_exchange` aren't allowed. There's no sign-in, so the targets' credentials decide what the developer can read, and with `allow_writes: true`, they can start the workflows in each target's `workflows`. Audit records go to stderr unless `audit_log_file` is set, since stdout carries MCP.

The agent picks the directory it launches the server in, so give `--config` as an absolute path. The server sees only the environment the agent passes it, so set `SSL_CERT_FILE` and the variables your `env` secrets name in the agent's MCP config, or use `file` secrets.

## `--watch-config`

With `--watch-config`, the server reloads its config while it runs, so a change such as a new target or authorization rule takes effect without a restart. It picks up a change to the `--config` file within a few seconds, and reloads at once on SIGHUP. Without the flag, the server reads its config only at startup, and SIGHUP stops it.

Tool calls that start after a reload use the new config, while calls in progress finish with the old one. The server logs each reload with the targets it added, removed and changed. If the new config is invalid, the server logs why and keeps the last good one until the file changes again or it gets SIGHUP.

Changing `listen`, `listen_tls`, `auth`, `audit_log_file` or `error_log_file` needs a restart. Until then, the server ignores the whole new config, including any changes in it that could otherwise reload, and logs which of these changed.

The server keeps the environment it started with, so a config whose `env` secret names a variable the server started without doesn't load until a restart. For secrets you add while the server runs, use `file` secrets, and put each new secret in place before the config that uses it. The server doesn't watch workflow files, so send it SIGHUP after changing only a workflow file.

The server picks up a config file that an editor replaces, and Kubernetes ConfigMap updates. A file that Docker bind-mounts on its own keeps its old contents in the container once an editor replaces it on the host, so mount its directory instead.

## Trusted CAs

Everything the server connects to over TLS, whether a target, a codec server, Temporal Cloud or your identity provider, needs a certificate that chains to a CA (certificate authority) the machine trusts. To trust a private CA, such as one that signs a self-hosted Temporal server's certificate, set the `SSL_CERT_FILE` or `SSL_CERT_DIR` environment variable. Either one can replace the machine's trusted CAs, so include the public CAs too, and a path that doesn't exist can leave the server trusting no CA, with no error at startup. On macOS, you can instead add the CA to the keychain and mark it trusted, which keeps the public CAs, as long as neither variable is set.

## Types

- `<string>`: A YAML string.
- `<boolean>`: `true` or `false`.
- `<host:port>`: A host and port, such as `127.0.0.1:8080` or `payments-prod.a1b2c.tmprl.cloud:7233`.
- `<url>`: An absolute URL.
- `<duration>`: A duration with a unit, such as `25s` or `1m30s`.
- `<json_schema>`: A [JSON Schema](https://json-schema.org/) written in YAML. Flow style, such as `{type: string}`, keeps it to one line.
- `<filename>`: The path of a file on the machine the server runs on. A relative path is relative to the config file's directory, not the directory the server starts in.
- `<secret>`: Where to read a secret, never the secret itself, as a map with one of these keys. The server doesn't start if it can't read a secret, and ignores whitespace around it, such as a trailing newline.
  - `env` (string): The name of an environment variable that holds the secret.
  - `file` (filename): The path of a file that holds only the secret. The server reads it again on every use, so a rotated secret takes effect without a restart. Replace the file in one step, such as with `mv`, so the server never finds it missing or empty.
