# Token exchange config reference

With a token exchange config, users sign in through Temporal Cloud and `temporal-mcp` calls Temporal as each of them, so each user sees and uses only the Temporal Cloud namespaces they can read, and the server holds no API key or certificate of its own. To set up token exchange for your account, contact your Temporal representative.

A config file with a top-level `token_exchange` section is a token exchange config. It has `token_exchange` and `namespaces` in place of the `targets`, `auth` and `authorization` sections of the [config reference](config.md), and the server rejects those three like any other key it does not know. The server does not start with a token exchange config in `--stdio` mode. [`examples/http-token-exchange-config.yaml`](../examples/http-token-exchange-config.yaml) shows a complete config.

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
      [ workflows:
          - type: <string>
            task_queue: <string>
            [ description: <string> ]
            [ input_schema: [ <json_schema>, ... ] ]
          # Or a YAML file with the fields above.
          - file: <filename> ]
      [ address: <host:port> ] ]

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

Required. Every request to `/mcp` must carry a valid access token from Temporal Cloud's identity provider, whose issuer is `https://login.tmprl.cloud/`. `resource`, `audience` and `required_scopes` are required and mean what they do in [`auth`](config.md#auth), and the server's protected resource metadata tells agents to sign in at that issuer and request `required_scopes`.

- `client_id` (string, required): The server's client ID at Temporal Cloud's identity provider, which the server authenticates as to exchange tokens.
- `private_key` (secret, required): Where to read that client's PEM RSA private key, in PKCS #1 or PKCS #8 form. The server does not start if it cannot read or parse the key.

To call Temporal as a user, the server exchanges the user's access token for a Temporal token ([RFC 8693](https://www.rfc-editor.org/rfc/rfc8693)), authenticating as `client_id` with a JWT that it signs with `private_key` using RS256 ([RFC 7523](https://www.rfc-editor.org/rfc/rfc7523)). It sends that token with each Temporal call it makes for the user, as it would an API key, including its calls to the Temporal Cloud Ops API. When an exchange fails, the server logs the cause, and [Interpreting Failures](identity-and-access.md#interpreting-failures) describes what the user sees.

## Each user's targets

A user's targets are the Temporal Cloud namespaces they can read. Each target is named by its namespace ID, such as `payments-prod.a1b2c`, has the namespace's description in Temporal Cloud, and takes its other settings from its entry in [`namespaces`](#namespaces).

`list_available_targets` lists the namespaces that the Cloud Ops API returns for the user's Temporal token, keeping those that are active or being updated, accept API keys and not mTLS, and on which a `DescribeNamespace` call as the user succeeds. If `DescribeNamespace` fails for a reason other than a permission denial, such as a timeout, the server also leaves the namespace out and logs the cause, and the result has `complete: false` with an `error` that names the first such namespace. If the token exchange or the Cloud Ops API call fails, `list_available_targets` fails.

Other tools don't use that list. A tool call names a namespace by its ID or an alias, and the server sends it with the user's Temporal token straight to `<namespace ID>.tmprl.cloud:7233`, or to the entry's `address`, so Temporal decides whether the user may make it. A namespace the user can't read returns `permission_denied`, a name that is neither a namespace ID nor an alias returns `not_found`, and a namespace that allows mTLS can't be used, because its endpoint takes no API keys.

`list_startable_workflows`, `start_workflow` and `check_connection` use a namespace's `workflows` and `codec` only after `DescribeNamespace` on it succeeds, so a user who can't read a namespace never sees its workflows or reaches its codec server.

## `namespaces`

Optional. A map from a namespace ID, which is the namespace's name, a dot and its account ID, to that namespace's settings. An entry only adds settings and never shows or hides a namespace, so a namespace without one is still a target for everyone who can read it, with no aliases, its payloads omitted and no workflows to start.

- `aliases` (list of strings, optional): Other names agents may use for the namespace, matched ignoring case like a target's [`aliases`](config.md#targets). An alias must not be empty or have the form of a namespace ID when case is ignored, and must differ from every other alias ignoring case.
- `payload_handling` (string, default `omit`): How tool responses show the namespace's payloads, one of `omit`, `passthrough` or `decode`, described under [Payloads and `codecs`](config.md#payloads-and-codecs).
- `codec` (string, required with `payload_handling: decode`): The name of the namespace's codec server in `codecs`, as with a target's [`codec`](config.md#targets).
- `workflows` (list, optional): The workflows that agents may start on the namespace with `start_workflow`, as with a target's [`workflows`](config.md#targets). With `allow_writes: true`, every user who can read the namespace may start them, as long as Temporal lets that user start workflows there.
- `address` (host:port, optional): Where the server connects to the namespace in place of its own endpoint, for private connectivity without private DNS, such as the AWS PrivateLink endpoint `vpce-0a1b2c.vpce-svc-3d4e5f.us-east-1.vpce.amazonaws.com:7233`. The server still asks for `<namespace ID>.tmprl.cloud` in the TLS handshake. With private DNS, the namespace's own endpoint already reaches the private endpoint, so `address` isn't needed.

## Shared settings

These work as they do in a config with targets:

- [`listen` and `listen_tls`](config.md#listen-and-listen_tls), where `listen` is required and may be any `host:port`, as with `auth`.
- [`allow_writes`](config.md#allow_writes).
- [`codecs`](config.md#payloads-and-codecs).
- [`audit_log_file` and `error_log_file`](config.md#audit_log_file-and-error_log_file).
- [`shutdown_timeout`](config.md#shutdown_timeout).

With [`--watch-config`](config.md#--watch-config), changes to `namespaces`, `codecs`, `allow_writes` and `shutdown_timeout` reload. A change to `token_exchange`, `listen`, `listen_tls`, `audit_log_file` or `error_log_file`, or a switch between a token exchange config and a config with targets, takes effect only on a restart, and the server reloads nothing from a config with such a change.
