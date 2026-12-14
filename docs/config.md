# Config reference

`temporal-mcp` reads its configuration from one YAML file, passed with `--config`, and rejects any key it does not know. In HTTP mode, the default, the server serves MCP over HTTP or HTTPS to many users and can authenticate them. In `--stdio` mode it serves the one agent (the AI application, an MCP client) that launches it, over stdin and stdout. [`examples/`](../examples) has a working config for each mode.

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
    # Required without token_exchange, not allowed with it.
    [ issuer: <url> ]
    audience: <string>
    required_scopes: [ <string>, ... ]
    [ scopes_supported: [ <string>, ... ] | default = required_scopes ]
    [ authorization_server: <url> | default = issuer ]
    [ token_exchange:
        client_id: <string>
        private_key: <secret>
        audience: <string> ] ]

# HTTP mode only. Required with auth unless it has token_exchange, not allowed otherwise.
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

A value in `< >` is a placeholder for a value of that type, defined under [Types](#types). A field in `[ ]` is optional, and `| default = x` is the value it takes when left out. When the brackets enclose a whole section, the section is optional, and the fields inside it without brackets are required when it is present. `[ <string>, ... ]` is a list, a list of maps shows one entry to repeat as needed, and a `<string>:` key is a name you choose. Sections without a comment are allowed in both modes.

## `targets`

Required in both modes, with at least one entry. Each target is one Temporal namespace that the server connects to. Agents name a target in each tool call, and the `list_available_targets` tool shows them each target's name, aliases, namespace, description and `payload_handling`.

- `name` (string, required): The name agents and authorization profiles use for the target. Names must be unique and are compared exactly, so `prod` and `Prod` are two different targets.
- `aliases` (list of strings, optional): Other names agents may use for the target. A target name in a tool call matches an alias ignoring case, but a `name` only exactly. An alias must not be empty, and must differ from every name and every other alias ignoring case, including its own target's name.
- `description` (string, required): What the target is, shown to agents so they can pick the right one.
- `address` (host:port, required): The namespace's gRPC endpoint, such as `my-namespace.a1b2c.tmprl.cloud:7233` or `localhost:7233`. Both the host and the port are required.
- `tls_server_name` (string, optional): The name the server asks for in the TLS handshake and checks the target's certificate against, instead of the `address` host, like the CLI's `--tls-server-name`. Set it when `address` is a private endpoint whose host the certificate does not name, such as an AWS PrivateLink endpoint for a Temporal Cloud namespace. Then `address` is the endpoint, such as `vpce-0a1b2c.vpce-svc-3d4e5f.us-east-1.vpce.amazonaws.com:7233`, and `tls_server_name` is the host of the namespace endpoint, such as `my-namespace.a1b2c.tmprl.cloud`. It must be a host name without a port, and is not allowed without `api_key`, `tls` or [`auth.token_exchange`](#token_exchange), since the server connects to a target with none of them in plaintext.
- `namespace` (string, required): The Temporal namespace, such as `my-namespace.a1b2c` or `default`.
- `api_key` (secret, optional): Where to read the API key the server connects with. `api_key:` with no value is an error.
- `tls` (optional): A client certificate the server presents to the target instead of an API key, as Temporal Cloud namespaces that use mTLS require. It is not allowed with `api_key`, and `tls:` with no value is an error.
  - `cert_file` (filename, required): Path of a PEM certificate chain, leaf first.
  - `key_file` (filename, required): Path of the certificate's PEM private key.
- `payload_handling` (string, default `omit`): How tool responses show the target's payloads, one of `omit`, `passthrough` or `decode`, described under [Payloads and `codecs`](#payloads-and-codecs).
- `codec` (string, required with `payload_handling: decode`): The name of the target's codec server in `codecs`. When set, it must be a key of `codecs`. With `payload_handling: decode` it decodes the target's payloads, and with any `payload_handling` it encodes the `input` of `start_workflow` and `query_workflow`. A target whose payloads are encrypted needs a `codec` even without `payload_handling: decode`, or the input of the runs that `start_workflow` starts is stored unencrypted.
- `workflows` (list, optional): The workflows that agents may start on the target with `start_workflow`, which starts no others. Without `authorization`, agents may start every one, and with it, only those that the caller's [profiles](#authorization) give. The `list_startable_workflows` tool shows agents the ones they may start.
  - `type` (string, required): The workflow type, such as `OrderBackfillWorkflow`. Types must be unique within the target and are compared exactly.
  - `task_queue` (string, required): The task queue that `start_workflow` starts the workflow's runs on.
  - `description` (string, optional): What the workflow does, shown to agents.
  - `input_schema` (list of JSON Schemas, optional): A [JSON Schema](https://json-schema.org/) for each of the workflow's arguments, in order, shown to agents so they can write its input. Like `description`, it is guidance for agents: the server does not check that the schemas are valid JSON Schemas, or check `start_workflow`'s input against them.

  An entry can instead have only a `file` key ([filename](#types)) with the path of a YAML file that holds the workflow, so that a script can write each workflow to its own file rather than into the config. The file has the keys above, and any other key is an error. JSON is valid YAML, so the file can also be JSON, such as `{"type": "OrderBackfillWorkflow", "task_queue": "orders"}`. The server reads the files at startup and checks each one like an entry in the config, and does not start if a file is missing, cannot be read or is not valid. With [`--watch-config`](#--watch-config), each reload reads the files again, but the server watches only the `--config` file, so send it SIGHUP after changing only a workflow file. Several targets can name the same file.

With an `api_key`, the server connects to the target over TLS and sends the key with each call, and with `tls` it connects over TLS and presents the certificate. With [`auth.token_exchange`](#token_exchange), it connects over TLS and sends the caller's own Temporal token with each call. With none of them, it connects in plaintext with no credentials, as for a local dev server. Over TLS, the Temporal server's own certificate must chain to a [trusted CA](#trusted-cas), as Temporal Cloud's does. The server treats a target as a Temporal Cloud target when its `tls_server_name`, or its `address` host when it has none, ends in `.tmprl.cloud` or `.api.temporal.io`. A Temporal Cloud target with an `api_key` also connects to the Temporal Cloud Ops API at `saas-api.tmprl.cloud:443` with the same key, which `list_search_attributes` and `search_workflows` use. A Temporal Cloud target with `tls` does not connect to the Cloud Ops API, which takes no client certificates, so `list_search_attributes` lists only the target's system search attributes, and `search_workflows` does not check that the names in its `fields` argument are search attributes on the target.

Without [`auth.token_exchange`](#token_exchange), give your server a credential with read-only access to the namespaces you specify. If you choose to allow agents to start workflows in any of those namespaces, your credential would instead need to provide read-write access respectively.

On Temporal Cloud, a client certificate (`tls`) cannot be limited to Read, so if the namespace accepts API keys, use an [API key](https://docs.temporal.io/cloud/api-keys) of a [service account](https://docs.temporal.io/cloud/manage-access/service-accounts) created for the server: a [namespace-scoped](https://docs.temporal.io/cloud/manage-access/service-accounts#scoped) one with the [Read permission](https://docs.temporal.io/cloud/manage-access/permissions-reference#namespace-level-permissions), or one with the Read-Only account role and Read on the namespace, and in either case Write instead of Read where agents may start runs. Read allows every call the server makes, including to the Cloud Ops API, except `start_workflow`'s. Do not use the **Generate API Key** button on a namespace's page, which issues a key for the namespace's service account, an account with the Admin permission by default that other clients, such as workers, may also use. On Temporal Cloud, a namespace that accepts only client certificates has no read-only option until you turn on API keys for it.

With `tls`, the server does not start if it cannot load the certificate and key, and starts with a warning in the log if the certificate has expired. It reads them again for each new connection to the target, so a renewed certificate takes effect without a restart once the Temporal server replaces the connection.

## Payloads and `codecs`

Payloads are your application's data in Temporal: workflow inputs and results, memos, heartbeat details and failure details. Each target's `payload_handling` says how tool responses show them:

- `omit` leaves each payload's data out and shows only its encoding and its size in bytes as stored, so you can tell whether `passthrough` would show it as JSON or it needs `decode`. A `binary/null` payload, such as the result of a workflow that returned nothing, shows encoding `binary/null` and size zero. It hides only payloads, so failure messages, stack traces, termination reasons and search attribute values are still shown.
- `passthrough` shows payloads as Temporal stores them, which the agent can read unless your application encrypts them. A payload with encoding `json/plain` or `json/protobuf`, such as one from the SDKs' default data converter, is shown as JSON, and a `binary/null` payload as JSON `null`. Any other payload, including one whose encoding says JSON but whose data is not valid JSON, is shown as its encoding and its data in base64.
- `decode` has the target's codec server decode payloads, and shows a decoded payload the way `passthrough` shows a stored one, except that a decoded payload with a JSON encoding but data that is not valid JSON is left out as with `omit`, showing its encoding and size as stored. If the request to the codec server fails, every payload in that response is left out the same way. Either way, each payload left out has an `error` saying why, such as `could not connect to the codec server: connection refused`, and the full cause goes to the log. The `error` never includes the codec server's URL or response.

`start_workflow` and `query_workflow` make each value of their `input` a payload with encoding `json/plain`, or `binary/null` for `null`. `check_connection` checks the codec server of every target with a `codec`.

A codec server is an HTTP service that encodes and decodes payloads, the same one the Temporal UI and CLI use. `codecs` is optional in both modes, and maps a name of your choosing, which targets give in their `codec` field, to a codec server:

- `endpoint` (url, required): The codec server's URL without the `/decode` or `/encode` path, the same value as the CLI's `--codec-endpoint`. It must be an `https` URL, or an `http` one only for `localhost` or a loopback IP address (or for any host with `allow_plain_http: true`), with a host and no user info, query (`?`) or fragment (`#`). `{namespace}` in it is replaced with the target's `namespace`, and each request also carries the namespace in an `X-Namespace` header. The server does not follow redirects, so the endpoint must be the codec server's final URL.
- `allow_plain_http` (boolean, default `false`): Allows an `http` endpoint on any host. Over plain HTTP, the decoded payloads, the input sent to be encoded, the `Authorization` header and any `passthrough_headers` travel unencrypted, so set it only when something else, such as a service mesh, encrypts the traffic. It has no effect on an `https` endpoint.
- `authorization_header` (secret, optional): Where to read the whole `Authorization` header value sent to the codec server, such as `Bearer abc`, like the CLI's `--codec-auth`. Without one, requests carry no `Authorization` header. The codec server must accept this value from `temporal-mcp`, which cannot pass on a user's Temporal Cloud login as the Temporal UI does. `authorization_header:` with no value is an error.
- `passthrough_headers` (list, optional): Headers that the server copies from the HTTP request of each tool call, as it reaches the server from the agent or a reverse proxy, onto that call's requests to the codec server, including `check_connection`'s. A header with several values is sent with all of them, and one missing from the request is not sent. The server does not check the values, so a codec server that relies on a header to identify the user needs a reverse proxy in front of this server that sets the header and drops any copy the agent sends. The server never writes the values to its logs or audit records, or to any `error` it returns. Header names are compared ignoring case. No two headers may share a `name` or a `send_as`, and no `name` or `send_as` may be `Content-Type`, `X-Namespace`, `Host`, `Content-Length`, `Connection`, `Keep-Alive`, `Proxy-Connection`, `Transfer-Encoding`, `TE`, `Trailer` or `Upgrade`, which the server or HTTP sets itself. It is HTTP mode only, and `passthrough_headers:` with no value or `[]` is an error.
  - `name` (string, required): The header's name on the tool call's request. It must be a valid HTTP header name other than `Authorization`, so that the agent's access token is never passed on.
  - `send_as` (string, default `name`): The header's name on requests to the codec server. It must be a valid HTTP header name other than `Authorization` on a codec with `authorization_header`. `send_as:` with no value is an error.

An `https` codec server's certificate must chain to a [trusted CA](#trusted-cas).

## `audit_log_file` and `error_log_file`

Optional in both modes. These send the server's audit records and logs to files.

- `audit_log_file` (filename, optional): The file the server appends its audit records to, one line of JSON for each tool call that passes the token check. Without it, the records go to stdout in HTTP mode and to stderr in `--stdio` mode.
- `error_log_file` (filename, optional): The file the server appends its logs to. Without it, the logs go to stderr in both modes. The `listening on` line and any error that stops the server still go to stderr.

The server creates each file with mode 0600 if it does not exist, and does not start if it cannot open one of them. It opens each file once, at startup, and never reopens it, so rotate the files with logrotate's `copytruncate` or restart the server after rotating them. Otherwise, after a rotation that renames a file, the server keeps writing to the renamed file, and its records are lost once that file is deleted.

## `listen` and `listen_tls`

These say where and how the server serves MCP in HTTP mode, and are not allowed in `--stdio` mode.

- `listen` (host:port, required in HTTP mode): The address the server binds to. MCP is served at the path `/mcp`. Without an `auth` section, the host must be a loopback IP address such as `127.0.0.1` or `::1`, because without auth anyone who can reach the port can use every tool the server offers on every target; a hostname such as `localhost`, an empty host such as `:8080`, and `0.0.0.0` are rejected. Requests must then also name a loopback host (`localhost`, `127.0.0.1` or `::1`) in their `Host` header, or they get a 403. With `auth`, any `host:port` is allowed, including `0.0.0.0:8443` or `:8443`.
- `listen_tls` (optional): With this section, the server serves HTTPS on `listen`. Without it, the server serves plain HTTP, for running behind a reverse proxy or load balancer that terminates TLS. `listen_tls:` with no value is an error.
  - `cert_file` (filename, required): Path of a PEM certificate chain, leaf first.
  - `key_file` (filename, required): Path of the certificate's PEM private key.

The server does not start if it cannot load the certificate and key, and starts with a warning in the log if the certificate has expired. It reads them again for each new connection, so a renewed certificate takes effect without a restart.

## `shutdown_timeout`

Optional in both modes, default `8s`; zero uses the default and negative values are rejected. After SIGINT or SIGTERM, or stdin closing in `--stdio` mode, the server waits this long for calls to finish, then cancels those still running and gives them another second to write their audit records. Set it at least a second shorter than the time your platform allows before SIGKILL. See [Shutdown](../README.md#shutdown).

## `allow_writes`

Optional in both modes, default `false`. Unless it is `true`, the server is read-only. Agents do not see the tools that write, such as `start_workflow`, and a call to one gets the same error as a call to a tool that does not exist. `list_startable_workflows` comes with `start_workflow`, so the same goes for it.

Without `authorization`, `allow_writes: true` lets every caller use the tools that write. With `authorization`, a caller may use one only through a [profile](#authorization) that lists it in `tools` and has its own `allow_writes: true`.

To turn writes off on a server with `authorization`, set the top-level `allow_writes` to `false`, or remove it. Profiles may keep their `allow_writes`, `workflows` and the tools that write in their `tools`. While the top-level flag is off, the server ignores the profiles' `allow_writes` and logs a warning naming each profile with `allow_writes: true` at startup and on each config reload. A [`--watch-config`](#--watch-config) reload applies the change to new requests.

## `auth`

Optional, HTTP mode only. With this section, every request to `/mcp` must carry a valid JWT access token from the identity provider that `issuer` names, and the server serves OAuth protected resource metadata, a JSON document that tells agents which identity provider to sign in with, at `/.well-known/oauth-protected-resource` followed by the path of `resource` (such as `/.well-known/oauth-protected-resource/mcp`). A server accepts tokens from one identity provider only, so to accept tokens from two, run two servers with different `resource` URLs. A config with `auth` must also have an [`authorization`](#authorization) section, unless it has [`token_exchange`](#token_exchange). `auth:` with no value is an error.

With [`token_exchange`](#token_exchange), users sign in through Temporal Cloud instead of an identity provider of your own, so the steps below for registering this server and the agents' client with your provider, and for copying values from a decoded access token, do not apply.

An agent gets its access token by signing the user in to the identity provider that the metadata names. The server verifies each token itself with the provider's signing keys, so the provider must issue access tokens as JWTs rather than opaque strings, signed with RS256, RS384, RS512, PS256, PS384, PS512, ES256, ES384, ES512 or EdDSA, with `exp` and `sub` claims, carrying this server's `audience` in their `aud` claim and each of `required_scopes` in their `scope` or `scp` claim.

When the agent signs the user in, it asks for the scopes in `scopes_supported`, which defaults to `required_scopes`, and sends the `resource` URL as the OAuth `resource` parameter. Register this server as an API with the provider, with `resource` as its identifier where the provider allows it, and give the API a scope that grants access to it, which goes in `required_scopes`. Some providers pick a token's `aud` from the requested scopes rather than from `resource`. Copy `issuer`, `audience` and `required_scopes` from a decoded access token.

The agent also needs a client ID the provider accepts, either a URL from which the provider reads the agent's details (a client ID metadata document) or one the agent registers for itself (dynamic client registration), if the provider and the agent both support it. Otherwise, register a public client (one with no secret) with the provider that uses PKCE, and have users enter its client ID in their agent. Its redirect URI is usually a loopback URL on a port the agent picks at random, so the provider must accept any port there.

- `resource` (url, required): The URL at which agents reach this server's MCP endpoint, such as `https://temporal-mcp.example.com/mcp`.
- `issuer` (url, required without `token_exchange`): The exact `iss` claim of the identity provider's tokens, including any trailing slash. When the server first verifies a token, it fetches the `issuer` URL, without any trailing slash, followed by `/.well-known/openid-configuration`, and the `issuer` in that document must equal this value exactly. It is not allowed with [`token_exchange`](#token_exchange), which always uses Temporal Cloud's issuer.
- `audience` (string, required): A value the `aud` claim of a token for this server must contain. It must identify this server as an API, such as its resource URL or API identifier, and never the client app users sign in with, because ID tokens issued to that app carry the same `aud` and would pass this check. Copy it from the `aud` claim of a decoded access token for this server.
- `required_scopes` (list of strings, required): The scopes every access token must carry, at least one. A token carries a scope when it is an entry of the token's `scope` or `scp` claim, where a string claim counts as a list of its space-separated entries, and matching is exact and case-sensitive. A valid token missing any of them gets a 403 with `error="insufficient_scope"` in the response's `WWW-Authenticate` challenge, before any [`authorization`](#authorization) rule is checked. Use the scope you gave this server's API, as it appears in the `scope` or `scp` claim of a decoded access token for this server, never one every token carries, such as `openid`.
- `scopes_supported` (list of strings, default `required_scopes`): The scopes agents request, advertised in the metadata and in the `WWW-Authenticate` challenge in place of `required_scopes`. Set it only when agents must request a scope by a different name than the one tokens carry, as in Microsoft Entra ID: agents request `api://<app-id>/Temporal.Read`, which goes here, and the token's `scp` claim holds `Temporal.Read`, which goes in `required_scopes`. The server does not use these to grant or deny access, but with some providers they decide the token's `aud`, as described above.
- `authorization_server` (url, default `issuer`): Where agents are told to sign in. Set it only when agents must sign in at a URL other than `issuer`; tokens must still carry `issuer` in their `iss` claim.

`resource`, `issuer` and `authorization_server` must each be an `https` URL, or an `http` one only for `localhost` or a loopback IP address, with a host and no user info, query or fragment. Each `required_scopes` and `scopes_supported` entry must be non-empty and contain only printable ASCII characters other than space, `"` and `\`.

### `token_exchange`

With this section, users sign in through Temporal Cloud instead of an identity provider of your own, and the server calls Temporal as each caller, so Temporal checks each caller's own permissions. The issuer is always Temporal Cloud's `https://login.tmprl.cloud/`, so `issuer` is not allowed. The server has no Temporal credential of its own, so no target may have an `api_key` or `tls`, and since Temporal decides what each caller may do, [`authorization`](#authorization) is not allowed either. Every caller may use every read-only tool on every target and, with [`allow_writes: true`](#allow_writes), start every workflow in a target's `workflows`, wherever Temporal allows it. Contact your Temporal representative to set up token exchange for your account. [`examples/http-token-exchange-config.yaml`](../examples/http-token-exchange-config.yaml) shows a complete config. `token_exchange:` with no value is an error.

The server exchanges each caller's access token for a Temporal token at the `token_endpoint` of Temporal Cloud's discovery document ([RFC 8693](https://www.rfc-editor.org/rfc/rfc8693)), authenticating as `client_id` with a JWT that it signs with `private_key` using RS256 ([RFC 7523](https://www.rfc-editor.org/rfc/rfc7523)). It sends the Temporal token with each Temporal call it makes for the caller, as it would an API key, including calls to the Temporal Cloud Ops API for a Temporal Cloud target. It reuses the Temporal token it gets for an access token until a minute before the `expires_in` of the exchange's response runs out, and when the response has no `expires_in`, it exchanges the access token again for the next call. When an exchange fails, the agent's error points to the server's log, which has the HTTP status and the response's `error` and `error_description` when the token endpoint answered with an error, and otherwise the cause, such as an unreachable token endpoint.

- `client_id` (string, required): The server's client ID at Temporal Cloud's identity provider, which the server authenticates as when it exchanges tokens.
- `private_key` (secret, required): Where to read the PEM RSA private key, in PKCS #1 or PKCS #8 form, that the server signs its JWTs with. The server does not start if it cannot read or parse the key.
- `audience` (string, required): The audience the server asks for in each exchange, which identifies Temporal as the service the Temporal token is for.

## `authorization`

Decides which tools each caller may use on which targets, and which of the targets' `workflows` it may start. It is HTTP mode only and not allowed without `auth`, because its rules match claims in the access tokens that `auth` verifies. It is required with `auth`, except with [`token_exchange`](#token_exchange), which does not allow it. Without `authorization`, every caller may use every read-only tool on every target. With [`allow_writes: true`](#allow_writes), callers may also use tools that write and start every workflow in a target's `workflows`. `authorization:` with no value is an error. [`examples/http-auth-config.yaml`](../examples/http-auth-config.yaml) shows a complete section.

- `profiles` (map from a profile name to a profile, required): Each profile lets a caller use its tools on each of its `targets`. Every tool is read-only except `start_workflow`, which a profile gives only when its `tools` lists it, and which brings `list_startable_workflows` with it; no other profile gives that tool. Without `tools`, a profile gives every other read-only tool not in `tools_deny`, including those that later versions of the server add, while with `tools` a new tool stays unavailable until you list it. `tools:` or `tools_deny:` with no value is an error, not the same as leaving it out.
  - `tools` (list of strings, default every read-only tool not in `tools_deny`): The tools the profile gives, at least one of `list_available_targets`, `check_connection`, `get_workflows`, `get_workflow_history`, `get_workflow_history_summary`, `query_workflow`, `get_task_queues`, `search_workflows`, `count_workflows`, `list_search_attributes` and `start_workflow`. Any other name is an error.
  - `tools_deny` (list of strings, optional): The tools the profile does not give, at least one. It is not allowed with `tools`, each name must be one that `tools` accepts, and it must leave the profile at least one tool.
  - `targets` (list of strings, required): At least one target, each given by its `name`, not an alias.
  - `workflows` (list of strings, required with `start_workflow`): The workflow types the profile lets a caller start, each on every one of its `targets` that has that type in its `workflows`. It is not allowed without `start_workflow`, and each type must be in the `workflows` of at least one of the profile's `targets`.
  - `allow_writes` (boolean, default `false`): Lets callers use the tools that write listed in the profile's `tools`, such as `start_workflow`, only when the top-level [`allow_writes`](#allow_writes) is also `true`. Otherwise those tools are hidden and calls to them are rejected. Unless the top-level `allow_writes` is `true`, the server ignores this field and logs a warning for a profile that sets it to `true`. A profile without `tools` gives only read-only tools, whatever its `allow_writes` says.
- `rules` (list, required): Which callers get which profile, at least one.
  - `claim_name` (string, required): The name of a top-level claim exactly as it appears in a decoded access token, so names such as `cognito:groups` or `https://example.com/roles` work as written. It must not have leading or trailing whitespace.
  - `claim_value` (string, required): The value the claim must equal, or one entry of it when the claim is a list. It must be a YAML string, so an unquoted number or boolean such as `42` or `true` is rejected; quote it (`"42"`) to match the string. A `scope` or `scp` claim that is a string counts as a list of its space-separated entries, so a value matching one of them must not contain a space, and each scope needs its own rule.
  - `profile` (string, required): The name of a profile in `profiles`.

A rule matches a caller whose access token has the claim `claim_name` as a string equal to `claim_value`, or as a list with `claim_value` as an entry. Matching is exact and case-sensitive, and a missing claim or a claim of another type does not match. A caller gets the profile of every rule it matches, and profiles combine per target: a profile that gives `get_workflows` on one target and another that gives `check_connection` on a second do not give `get_workflows` on the second. Agents see only the tools the caller may use on some target, and `list_available_targets` lists every target the caller may use some tool on. A caller that matches no rule may use no tool and sees no target, although its token is still accepted.

Rules should match only claims that neither the user nor the client can set, such as the groups or roles your identity provider assigns. A rule on a claim the user or client can choose, such as `email`, lets them choose their own profile. A scope records what the client was granted rather than who the user is, so prefer groups or roles to scopes. Copy `claim_name` and `claim_value` from a decoded access token of a real user rather than from the identity provider's console, which may show display names or leave out claims the token does not carry.

## `--stdio` mode

In `--stdio` mode the config has `targets` and, optionally, `codecs`, `audit_log_file`, `error_log_file`, `shutdown_timeout` and `allow_writes`; `listen`, `listen_tls`, `auth`, `authorization` and a codec's `passthrough_headers` are not allowed. Since stdout carries MCP messages, audit records go to stderr unless `audit_log_file` is set. There is no authorization, so the targets' API keys and client certificates decide what the developer can read. With `allow_writes: true`, the developer can also start runs of the workflows in the targets' `workflows`, and no others, when those credentials allow it. The agent picks the directory it starts the server in, so give the `--config` path as an absolute path. The server sees only the environment the MCP client passes it, so set `SSL_CERT_FILE` and any variable an `env` secret names as literal values in the client's config, or use `file` secrets.

## `--watch-config`

With the `--watch-config` flag, in either mode, the server reloads its config while it runs, so that a change such as a new target or authorization rule takes effect without a restart. It reads the `--config` file every 2 seconds and reloads it once two reads in a row agree on new contents, and on SIGHUP it reloads it at once. Without the flag, the server reads its config only at startup, and SIGHUP stops it.

A reload loads and checks the config as startup does, including reading its secrets. Tool calls that start after a reload use the new config, while those in progress finish with the one they started with. MCP clients see a change to their tools when they next list them. The server logs each reload with the names of the targets it added, removed and changed. If the new config is invalid, the server logs why and keeps the last good one until the file changes again or it gets SIGHUP.

`listen`, `listen_tls`, `auth`, `audit_log_file` and `error_log_file` take effect only on a restart, so the server reloads nothing from a config that changes one of them, and logs which ones changed. A reload does change `shutdown_timeout`, which the server reads when it starts shutting down.

The server reads an `env` secret from the environment it started with, which a reload does not change, so a config whose `env` secret names a variable the server started without fails to reload until the server restarts with it set. With `--watch-config`, use `file` secrets, which the server reads from disk on each use, for the secrets you add while it runs. Put a new secret in place before the config that uses it, since a reload that cannot read a secret leaves the server on its last good config until the config file changes again or it gets SIGHUP.

The server reads the file at the `--config` path each time, following symlinks, so it sees a file that an editor replaces and a Kubernetes ConfigMap update, which swaps a symlink in the mounted directory. A file that Docker bind-mounts on its own keeps its old contents in the container once an editor replaces it on the host, so mount its directory instead.

## Trusted CAs

The server checks that the certificate of everything it connects to over TLS, whether a target, a codec server, the Temporal Cloud Ops API or an identity provider, chains to a CA (certificate authority) the machine trusts. To add a private CA, such as one that signs a self-hosted Temporal server's certificate, set the `SSL_CERT_FILE` or `SSL_CERT_DIR` environment variable. Either one can replace the machine's trusted CAs for all of those connections, so it must include the public CAs too. A path to a file that does not exist can leave the server trusting no CA, with no error at startup. On macOS, adding the CA to the keychain and marking it trusted also works and keeps the public CAs, but only while neither variable is set.

## Types

- `<string>`: A YAML string.
- `<boolean>`: A YAML boolean, `true` or `false`.
- `<host:port>`: A host and port, such as `127.0.0.1:8080` or `my-namespace.a1b2c.tmprl.cloud:7233`.
- `<url>`: An absolute URL. Each field that takes one says which schemes it allows.
- `<json_schema>`: A [JSON Schema](https://json-schema.org/) written in YAML; flow style, such as `{type: string}`, keeps it to one line. The server shows it to agents as JSON, so its numbers must be finite and its map keys strings or integers.
- `<filename>`: The path of a file on the machine the server runs on. A relative path resolves against the config file's directory, not the directory the server is started in.
- `<secret>`: Where to read a secret, never the secret itself. It is a map with exactly one of these keys, and either form is trimmed of surrounding whitespace:
  - `env` (string): The name of an environment variable holding the secret. The server reads it at startup and on every use, and does not start if it is unset or empty.
  - `file` (filename): The path of a file holding only the secret itself, such as the API key. The server reads it at startup, and does not start if the file cannot be read or is empty. It reads the file again on every use, so a rotated secret takes effect without a restart, and a use fails if the file cannot be read or is empty, with the cause in the log.

  A secret field with no value, such as `authorization_header:` on its own line, is an error.
