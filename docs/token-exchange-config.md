# Token exchange config reference

With token exchange enabled, users sign in to use `temporal-mcp` via Temporal Cloud authentication rather than through the IdP of your choice. Then, all calls made by `temporal-mcp` forward the signed-in user's own identity (instead of the MCP server's own identity). One major advantage of enabling token exchange is that it replaces the `auth` and `authorization` sections in your config, and instead offloads every access decision to Temporal Cloud. Contact your Temporal representative to set up token exchange for your account.

## Config file layout

A config file with a top-level `token_exchange` section is a token exchange config. It has `token_exchange` and `namespaces` in place of the `targets`, `auth` and `authorization` sections of the [config reference](config.md). The server does not start with a token exchange config in `--stdio` mode. [`examples/http-token-exchange-config.yaml`](../examples/http-token-exchange-config.yaml) shows a complete config.

```yaml
token_exchange:
  resource: <url>
  [ required_scopes: [ <string>, ... ] ]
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

See the [config reference](config.md#config-file-layout) for additional notation and type information.

## `token_exchange`

Required. Users sign in through Temporal Cloud's identity provider (`https://login.tmprl.cloud/`), and `resource` works the same as in [`auth`](config.md#auth). Access tokens must carry `resource` in their `aud` claim.

- `required_scopes` (list of strings, optional): The scopes that every access token must carry in its `scope` or `scp` claim, matched exactly. Set it only if Temporal Cloud issued a scope for this server. Without it, any user with an access token that Temporal Cloud issued for this server can connect, and their Temporal Cloud roles still decide what they can do.
- `client_id` (string, required): The server's client ID at Temporal Cloud's identity provider.
- `private_key` (secret, required): Where to read that client's PEM RSA private key, in PKCS #1 or PKCS #8 form. The server does not start if it cannot read or parse the key.

When a token exchange fails, the server logs the cause, and [Interpreting Failures](identity-and-access.md#interpreting-failures) describes what the user sees.

## Each user's targets

Each user sees the Temporal Cloud namespaces they can read, as long as the namespace is active (or being updated) and uses API keys rather than mTLS. A target is named by its namespace ID, such as `payments-prod.a1b2c`, and shows the namespace's description from Temporal Cloud, plus any settings from its entry in [`namespaces`](#namespaces). Temporal Cloud decides what each user can do on a namespace, and users only see a namespace's workflows and codec if they can read it.

## `namespaces`

Optional. Use this to add settings to specific namespaces, keyed by namespace ID (the namespace's name, a dot and its account ID). An entry doesn't control who sees a namespace, so a namespace without one still shows up for everyone who can read it, just with no aliases, payloads omitted and no workflows to start.

- `aliases` (list of strings, optional): Other names agents may use for the namespace, matched ignoring case like a target's [`aliases`](config.md#targets). Aliases can't be empty, can't look like a namespace ID, and must be unique, all ignoring case.
- `payload_handling` (string, default `omit`): How tool responses show the namespace's payloads, one of `omit`, `passthrough` or `decode`, described under [Payloads and `codecs`](config.md#payloads-and-codecs).
- `codec` (string, required with `payload_handling: decode`): The name of the namespace's codec server in `codecs`, as with a target's [`codec`](config.md#targets).
- `workflows` (list, optional): The workflows that agents may start on the namespace with `start_workflow`, as with a target's [`workflows`](config.md#targets). With `allow_writes: true`, every user who can read the namespace may start them, as long as Temporal lets that user start workflows there.
- `address` (host:port, optional): Use this if you reach Temporal Cloud over private connectivity without private DNS, such as an AWS PrivateLink endpoint like `vpce-0a1b2c.vpce-svc-3d4e5f.us-east-1.vpce.amazonaws.com:7233`. The server connects there instead of the namespace's own endpoint, but still asks for `<namespace ID>.tmprl.cloud` in the TLS handshake. With private DNS set up, you don't need it.

## Shared settings

These work as they do in a config with targets:

- [`listen` and `listen_tls`](config.md#listen-and-listen_tls), where `listen` is required and may be any `host:port`, as with `auth`.
- [`allow_writes`](config.md#allow_writes).
- [`codecs`](config.md#payloads-and-codecs).
- [`audit_log_file` and `error_log_file`](config.md#audit_log_file-and-error_log_file).
- [`shutdown_timeout`](config.md#shutdown_timeout).

With [`--watch-config`](config.md#--watch-config), the server picks up changes to `namespaces`, `codecs`, `allow_writes` and `shutdown_timeout` without a restart. Changing `token_exchange`, `listen`, `listen_tls`, `audit_log_file` or `error_log_file`, or switching to or from a token exchange config, needs a restart, and until then the server ignores the whole new config, including any changes in it that could otherwise reload.
