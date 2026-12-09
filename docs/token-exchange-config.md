# Token exchange config reference

A token exchange config runs `temporal-mcp` for Temporal Cloud namespaces without a credential of its own. Users sign in through Temporal Cloud, the server exchanges each user's access token for a Temporal token and makes every Temporal call for that user with it, and each user's targets are the Temporal Cloud namespaces they can read, so Temporal decides what each user can see and do. Contact your Temporal representative to set up token exchange for your account.

A config file with a top-level `token_exchange` section is a token exchange config, and it has the layout below instead of the one in the [config reference](config.md). The server rejects any key it does not know, including `targets`, `auth` and `authorization`, and does not start with a token exchange config in `--stdio` mode. [`examples/http-token-exchange-config.yaml`](../examples/http-token-exchange-config.yaml) shows a complete config.

## Config file layout

```yaml
token_exchange:
  resource: <url>
  audience: <string>
  required_scopes: [ <string>, ... ]
  client_id: <string>
  private_key: <secret>

[ namespaces:
    # A namespace ID, such as payments-prod.a1b2c.
    <string>:
      [ aliases: [ <string>, ... ] ]
      [ payload_handling: <string> | default = omit ]
      [ codec: <string> ]
      [ address: <host:port> ]
      [ workflows:
          - type: <string>
            task_queue: <string>
            [ description: <string> ]
            [ input_schema: [ <json_schema>, ... ] ]
          # Or a YAML file with the fields above.
          - file: <filename> ] ]

# As in the config reference.
listen: <host:port>
[ listen_tls: ... ]
[ allow_writes: <boolean> | default = false ]
[ codecs: ... ]
[ audit_log_file: <filename> ]
[ error_log_file: <filename> ]
[ shutdown_timeout: <duration> | default = 8s ]
```

The notation and the types are those of the [config reference](config.md#config-file-layout).

## `token_exchange`

Required. Every request to `/mcp` must carry a valid access token from Temporal Cloud's identity provider, whose issuer is `https://login.tmprl.cloud/`. The server serves the OAuth protected resource metadata as it does with [`auth`](config.md#auth), naming that issuer as the place to sign in and `required_scopes` as the scopes to request.

- `resource` (url, required): The URL at which agents reach this server's MCP endpoint, as in [`auth`](config.md#auth).
- `audience` (string, required): A value the `aud` claim of a token for this server must contain, as in `auth`.
- `required_scopes` (list of strings, required): The scopes every access token must carry, as in `auth`.
- `client_id` (string, required): The server's client ID at Temporal Cloud's identity provider, which the server authenticates as when it exchanges tokens.
- `private_key` (secret, required): Where to read the PEM RSA private key, in PKCS #1 or PKCS #8 form, that the server signs its JWTs with. The server does not start if it cannot read or parse the key.

The server exchanges each caller's access token for a Temporal token at the `token_endpoint` of the issuer's discovery document ([RFC 8693](https://www.rfc-editor.org/rfc/rfc8693)), authenticating as `client_id` with a JWT that it signs with `private_key` using RS256 ([RFC 7523](https://www.rfc-editor.org/rfc/rfc7523)). It sends the Temporal token with each Temporal call it makes for the caller, as it would an API key, including its calls to the Temporal Cloud Ops API. When an exchange fails, the tool call fails, or `check_connection` reports a failed `server` stage. The server's log has the HTTP status and the token endpoint's `error` and `error_description` when it answered with an error, and otherwise the cause, such as an unreachable token endpoint.

## Each user's targets

Each time a user calls `list_available_targets`, the server lists the namespaces that the Cloud Ops API's `GetNamespaces` returns for the user's Temporal token, keeps those that are active or being updated and accept API keys and not mTLS, and calls `DescribeNamespace` on each. It shows the namespaces where that call succeeds, so a namespace the user may not read is not shown. When `DescribeNamespace` fails for a reason other than a denial, such as a timeout, the namespace is left out, the server logs the cause, and `list_available_targets` returns `complete: false` with an `error` that names the first such namespace. A failed token exchange or `GetNamespaces` call fails `list_available_targets` with its error.

A tool call that names a namespace goes straight to the namespace's endpoint, `<namespace ID>.tmprl.cloud:7233`, or its entry's `address`, with the user's Temporal token, and Temporal decides whether the user may make it, so a namespace the user may not read returns `permission_denied`. A name that is neither a namespace ID nor an alias in `namespaces` returns `not_found`, and a namespace that allows mTLS can't be used, because its namespace endpoint accepts only client certificates. `list_startable_workflows`, `start_workflow` and `check_connection` use a namespace's `workflows` and `codec` only once `DescribeNamespace` on the namespace succeeds, so a user who may not read it never sees its workflows or reaches its codec server.

Each target's name is the namespace ID, such as `payments-prod.a1b2c`, and its description is the namespace's description in Temporal Cloud. Its aliases, `payload_handling`, `codec` and `workflows` come from its entry in [`namespaces`](#namespaces), and a namespace without an entry has no aliases, has its payloads omitted and has no workflows to start.

## `namespaces`

Optional. A map from a namespace ID to the settings that apply when the namespace is one of a user's targets. An entry never shows or hides a namespace, so a namespace without one is still a target for every user who can read it.

- `aliases` (list of strings, optional): Other names agents may use for the namespace, as with a target's [`aliases`](config.md#targets). An alias must not have the form of a namespace ID when case is ignored, and must differ from every other alias ignoring case.
- `payload_handling` (string, default `omit`): How tool responses show the namespace's payloads, one of `omit`, `passthrough` or `decode`, described under [Payloads and `codecs`](config.md#payloads-and-codecs).
- `codec` (string, required with `payload_handling: decode`): The name of the namespace's codec server in `codecs`.
- `workflows` (list, optional): The workflows that agents may start on the namespace with `start_workflow`, as with a target's [`workflows`](config.md#targets). With `allow_writes: true`, every user who can read the namespace may start them, wherever Temporal allows it.
- `address` (host:port, optional): Where the server connects to the namespace instead of its own endpoint, for private connectivity without private DNS, such as an AWS PrivateLink endpoint like `vpce-0a1b2c.vpce-svc-3d4e5f.us-east-1.vpce.amazonaws.com:7233`. The server still asks for `<namespace ID>.tmprl.cloud` in the TLS handshake. With private DNS, the namespace's own endpoint already reaches the private endpoint, so no `address` is needed.

## Shared settings

These mean what they do in a config with targets.

- [`listen` and `listen_tls`](config.md#listen-and-listen_tls), where `listen` is required and may be any `host:port`, as with `auth`.
- [`allow_writes`](config.md#allow_writes).
- [`codecs`](config.md#payloads-and-codecs).
- [`audit_log_file` and `error_log_file`](config.md#audit_log_file-and-error_log_file).
- [`shutdown_timeout`](config.md#shutdown_timeout).

With [`--watch-config`](config.md#--watch-config), changes to `namespaces`, `codecs`, `allow_writes` and `shutdown_timeout` reload. Changes to `token_exchange`, `listen`, `listen_tls`, `audit_log_file` and `error_log_file`, and a switch between a token exchange config and a config with targets, take effect only on a restart, so the server reloads nothing from a config with such a change.
