// Package config parses and validates the contents of the server configuration file.
package config

import (
	"bytes"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"go.yaml.in/yaml/v3"
	"golang.org/x/net/http/httpguts"
)

// DefaultShutdownTimeout is the ShutdownTimeout of a config that does not set one.
const DefaultShutdownTimeout = 8 * time.Second

// Config is the server configuration. Parse reads it from a config file with targets or, if the file has a
// top-level token_exchange section, from a token exchange config file.
type Config struct {
	Settings `yaml:",inline"`
	Targets  []Target `yaml:"targets"`
	// Auth, when set, requires every MCP request to carry a valid access token.
	Auth *Auth `yaml:"auth"`
	// Authorization decides which tools each caller may use on which targets. A config file with targets must
	// have it with Auth and must not have it without.
	Authorization *Authorization `yaml:"authorization"`
	// TokenExchange is the token_exchange section of a token exchange config file, whose Targets are its namespaces
	// entries, each with the entry's address if it has one. Over HTTP, Auth checks the section's access tokens. With
	// --stdio, Auth is nil and the server signs in to Temporal Cloud itself. A tool call may name any Temporal Cloud
	// namespace, and Temporal Cloud decides whether the caller may use it.
	TokenExchange *TokenExchange `yaml:"-"`
}

// Settings are the settings that config files of both kinds have.
type Settings struct {
	// Listen is the host:port the HTTP server binds to. Without Auth, the host must be a loopback IP.
	Listen string `yaml:"listen"`
	// ListenTLS, when set, makes the server serve HTTPS on Listen rather than plain HTTP.
	ListenTLS *Certificate `yaml:"listen_tls"`
	// ShutdownTimeout is how long the server waits for the tool calls in progress
	// after SIGINT, SIGTERM or stdin closing before it cancels them. Zero means DefaultShutdownTimeout.
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	// Codecs are the codec servers that targets and namespaces name in their codec field, by name.
	Codecs map[string]Codec `yaml:"codecs"`
	// AllowWrites, when true, lets the server offer and run the tools that write, such as start_workflow. With
	// Authorization, only the profiles with their own AllowWrites give them.
	AllowWrites bool `yaml:"allow_writes"`
	// AuditLogFile is the path of the file the server appends audit records to; stdout, or stderr over stdio, if empty.
	AuditLogFile string `yaml:"audit_log_file"`
	// ErrorLogFile is the path of the file the server appends its logs to; stderr if empty.
	ErrorLogFile string `yaml:"error_log_file"`
}

// Certificate is a certificate and its private key, in files that are read again
// for every TLS handshake, so a renewed certificate takes effect for new
// connections without a restart.
type Certificate struct {
	// CertFile is the path of a PEM certificate chain, leaf first.
	CertFile string `yaml:"cert_file"`
	// KeyFile is the path of the certificate's PEM private key.
	KeyFile string `yaml:"key_file"`
}

// Load reads the certificate and its key from their files.
func (c *Certificate) Load() (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, err
	}
	return &cert, nil
}

// Check loads the certificate and its key, failing if they cannot be loaded,
// and logs a warning to logger if the certificate has expired.
func (c *Certificate) Check(logger *slog.Logger) error {
	cert, err := c.Load()
	if err != nil {
		return err
	}
	if time.Now().After(cert.Leaf.NotAfter) {
		logger.Warn("certificate has expired, so TLS handshakes with it fail until it is renewed", "cert_file", c.CertFile, "not_after", cert.Leaf.NotAfter)
	}
	return nil
}

// Authorization gives each caller the profiles of the rules its access token
// matches. A caller that matches no rule may use no tool on any target.
type Authorization struct {
	Profiles map[string]Profile `yaml:"profiles"`
	Rules    []Rule             `yaml:"rules"`
}

// Profile is permission to use its tools on each of Targets, which are target names,
// and to start each workflow type in Workflows on each of Targets that declares it.
// Its tools are Tools, plus list_startable_workflows if Tools has start_workflow, or, if
// Tools is nil, every read-only tool except list_startable_workflows and those in ToolsDeny.
// A tool that writes, such as start_workflow, is available only when both
// Config.AllowWrites and AllowWrites are true.
type Profile struct {
	Tools       []string `yaml:"tools"`
	ToolsDeny   []string `yaml:"tools_deny"`
	Targets     []string `yaml:"targets"`
	Workflows   []string `yaml:"workflows"`
	AllowWrites bool     `yaml:"allow_writes"`
}

// Rule gives Profile to callers whose access token has the top-level claim
// named ClaimName as a string equal to ClaimValue, or as an array with a string
// element equal to it. A string claim named scope or scp counts as an array of
// its space-separated entries.
type Rule struct {
	ClaimName  string `yaml:"claim_name"`
	ClaimValue string `yaml:"claim_value"`
	Profile    string `yaml:"profile"`
}

// Auth configures the server as an OAuth resource server that accepts JWT access tokens from one identity provider.
type Auth struct {
	// Resource is the URL at which clients reach this server's MCP endpoint.
	Resource string `yaml:"resource"`
	// Issuer is the exact iss claim of the identity provider's tokens.
	Issuer string `yaml:"issuer"`
	// Audience must identify this server's API, never the client app, whose ID tokens carry the client's aud.
	Audience string `yaml:"audience"`
	// RequiredScopes are the scopes every access token must have in its scope or scp claim.
	RequiredScopes []string `yaml:"required_scopes"`
	// ScopesSupported are the scopes advertised to clients; RequiredScopes if empty. They do not grant or deny access.
	ScopesSupported []string `yaml:"scopes_supported"`
	// AuthorizationServer is the authorization server advertised to clients; Issuer if empty.
	AuthorizationServer string `yaml:"authorization_server"`
}

// TemporalCloudIssuer is the issuer of Temporal Cloud's access tokens.
const TemporalCloudIssuer = "https://login.tmprl.cloud/"

// NamespaceID matches a Temporal Cloud namespace ID: the namespace's name, a dot and its account ID.
var NamespaceID = regexp.MustCompile(`^[a-z][a-z0-9-]*[a-z0-9]\.[a-z0-9]+$`)

// foldASCII returns s with each rune that equals an ASCII letter ignoring case, as strings.EqualFold compares them,
// replaced by that letter in lower case, so that NamespaceID matches it if some name equal to s ignoring case has the
// form of a namespace ID.
func foldASCII(s string) string {
	return strings.Map(func(r rune) rune {
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f <= unicode.MaxASCII {
				return unicode.ToLower(f)
			}
		}
		return r
	}, s)
}

// NamespaceSettings are the settings of a namespace in a token exchange config.
type NamespaceSettings struct {
	TargetSettings `yaml:",inline"`
	// Address, when set, is the host:port that the server connects to the namespace at, such as a private endpoint,
	// instead of the namespace's own endpoint, whose host the server still asks for in the TLS handshake.
	Address string `yaml:"address"`
}

// tokenExchangeFile is the contents of a token exchange config file.
type tokenExchangeFile struct {
	Settings      `yaml:",inline"`
	TokenExchange TokenExchange `yaml:"token_exchange"`
	// Namespaces are the settings of the namespaces with the given IDs, which never show or hide a namespace.
	Namespaces map[string]NamespaceSettings `yaml:"namespaces"`
}

// TokenExchange makes the server accept access tokens from Temporal Cloud's issuer, checked as Auth's are, against
// RequiredScopes and with Resource as the audience, and exchange each one for a Temporal token (RFC 8693),
// authenticating to the issuer as ClientID with a private key JWT (RFC 7523). With --stdio, it has none of these
// fields, and the server signs in to Temporal Cloud as the user instead.
type TokenExchange struct {
	Resource       string   `yaml:"resource"`
	RequiredScopes []string `yaml:"required_scopes"`
	ClientID       string   `yaml:"client_id"`
	// PrivateKey says where to read the PEM RSA private key that the server signs its client assertions with.
	PrivateKey Secret `yaml:"private_key"`
}

// LoadKey reads the private key and parses it as a PEM RSA private key, in PKCS #1 or PKCS #8 form.
func (e *TokenExchange) LoadKey() (*rsa.PrivateKey, error) {
	data, err := e.PrivateKey.Read()
	if err != nil {
		return nil, err
	}
	if block, _ := pem.Decode([]byte(data)); block != nil {
		if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
			return key, nil
		}
		if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
			if key, ok := key.(*rsa.PrivateKey); ok {
				return key, nil
			}
		}
	}
	return nil, errors.New("not a PEM RSA private key")
}

// Target is a named Temporal namespace at an address that the server connects to.
type Target struct {
	Name           string `yaml:"name"`
	Description    string `yaml:"description"`
	Address        string `yaml:"address"`
	TargetSettings `yaml:",inline"`
	// TLSServerName, when set, replaces Address's host as the name the server
	// asks for in the TLS handshake and checks the target's certificate against,
	// for an Address whose host the certificate does not name, such as a private
	// endpoint. A config file's target must have APIKey or TLS with it.
	TLSServerName string `yaml:"tls_server_name"`
	Namespace     string `yaml:"namespace"`
	// APIKey says where to read the target's API key.
	APIKey *Secret `yaml:"api_key"`
	// TLS is the client certificate the server presents to the target instead of
	// an API key. With either, or with a token exchange config, the server connects
	// over TLS; otherwise it connects in plaintext with no credentials.
	TLS *Certificate `yaml:"tls"`
}

// TargetSettings are the settings of a target that a token exchange config's namespaces also have.
type TargetSettings struct {
	Aliases []string `yaml:"aliases"`
	// PayloadHandling says how tool responses show the target's payloads:
	// PayloadOmit, PayloadPassthrough or PayloadDecode. Empty means PayloadOmit.
	PayloadHandling string `yaml:"payload_handling"`
	// Codec is the name of the target's codec server in Config.Codecs, which
	// encodes the input of start_workflow and query_workflow and, when
	// PayloadHandling is PayloadDecode, decodes the target's payloads. It is
	// required with PayloadDecode.
	Codec string `yaml:"codec"`
	// PayloadRedactionServer, when set, is the URL of a server that redacts the
	// payloads tool responses show, taking and returning them as a codec server's
	// /decode does. It is not allowed with PayloadOmit.
	PayloadRedactionServer string `yaml:"payload_redaction_server"`
	// Workflows are the workflows that start_workflow may start on the target.
	Workflows []Workflow `yaml:"workflows"`
}

// Workflow is a workflow type that start_workflow may start, on its task queue.
type Workflow struct {
	// File, when set, is the path of the YAML file that the other fields were read from.
	File        string `yaml:"file"`
	Type        string `yaml:"type"`
	TaskQueue   string `yaml:"task_queue"`
	Description string `yaml:"description"`
	// InputSchema is a JSON Schema for each of the workflow's arguments, in order,
	// which the server shows agents as given and does not validate as JSON Schemas.
	InputSchema []any `yaml:"input_schema"`
}

// readFile sets w's other fields from the workflow in File, decoded like the
// config, and returns the nodes of its keys.
func (w *Workflow) readFile() (workflowKeyNodes, error) {
	var keys workflowKeyNodes
	data, err := os.ReadFile(w.File)
	if err != nil {
		return keys, err
	}
	path := w.File
	if err := decodeYAML("workflow file", data, w, &keys); err != nil {
		return keys, fmt.Errorf("%s: %w", path, err)
	}
	if keys.File.Kind != 0 {
		return keys, fmt.Errorf("%s: file: not allowed in a workflow file", path)
	}
	return keys, nil
}

// The values of Target.PayloadHandling.
const (
	// PayloadOmit leaves each payload's data out of tool responses, showing only its
	// encoding and size.
	PayloadOmit = "omit"
	// PayloadPassthrough shows each payload as stored: as JSON if it is JSON or
	// null, and otherwise in base64.
	PayloadPassthrough = "passthrough"
	// PayloadDecode shows each payload as the target's codec server decodes it.
	PayloadDecode = "decode"
)

// Codec is a codec server, which encodes and decodes payloads over HTTP for the Temporal UI and CLI.
type Codec struct {
	// Endpoint is the codec server's URL, without the /decode or /encode path.
	// The placeholder {namespace} in it stands for the namespace of the target.
	Endpoint string `yaml:"endpoint"`
	// AllowPlainHTTP allows an http Endpoint on any host, not only a loopback one.
	AllowPlainHTTP bool `yaml:"allow_plain_http"`
	// AuthorizationHeader says where to read the whole value of the Authorization
	// header sent to the codec server, such as "Bearer abc". Without one, requests
	// carry no Authorization header.
	AuthorizationHeader *Secret `yaml:"authorization_header"`
	// PassthroughHeaders are the headers of a tool call's HTTP request that the
	// server copies onto that call's requests to the codec server.
	PassthroughHeaders []PassthroughHeader `yaml:"passthrough_headers"`
}

// PassthroughHeader is a header of a tool call's HTTP request that the server
// forwards to the codec server, with all its values.
type PassthroughHeader struct {
	// Name is the header's name on the tool call's request, compared ignoring case.
	Name string `yaml:"name"`
	// SendAs is the header's name on the codec request; Name if nil.
	SendAs *string `yaml:"send_as"`
}

// OutgoingName returns the name the header is sent under to the codec server.
func (h PassthroughHeader) OutgoingName() string {
	if h.SendAs != nil {
		return *h.SendAs
	}
	return h.Name
}

// outgoingField returns the config field that gives OutgoingName.
func (h PassthroughHeader) outgoingField() string {
	if h.SendAs != nil {
		return "send_as"
	}
	return "name"
}

// Secret says where to read a secret from. Exactly one field is set.
type Secret struct {
	// Env is the name of an environment variable holding the secret, read at startup and on every use.
	Env string `yaml:"env"`
	// File is the path of a file holding the secret, read at startup and on every use.
	File string `yaml:"file"`
}

// Read returns the secret, trimmed of surrounding whitespace. It reads the
// environment variable or file on every call, and fails if the variable is unset
// or empty or the file cannot be read or is empty.
func (s *Secret) Read() (string, error) {
	if s.Env != "" {
		v := strings.TrimSpace(os.Getenv(s.Env))
		if v == "" {
			return "", fmt.Errorf("environment variable %s is unset or empty", s.Env)
		}
		return v, nil
	}
	data, err := os.ReadFile(s.File)
	if err != nil {
		return "", err
	}
	v := strings.TrimSpace(string(data))
	if v == "" {
		return "", fmt.Errorf("%s is empty", s.File)
	}
	return v, nil
}

// CheckSecrets reads every secret in c once: each target's api_key, each
// codec's authorization_header and, over HTTP, the token exchange's private_key. It fails if
// an environment variable is unset or empty, a file cannot be read or is empty, or
// the private_key is not a PEM RSA private key, and reports every such secret.
// Parse and ParseStdio read no secrets, so the server calls CheckSecrets after
// loading its config.
func (c *Config) CheckSecrets() error {
	var errs []error
	for i, t := range c.Targets {
		if t.APIKey != nil {
			if _, err := t.APIKey.Read(); err != nil {
				errs = append(errs, fmt.Errorf("targets[%d]: api_key: %w", i, err))
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Codecs)) {
		if h := c.Codecs[name].AuthorizationHeader; h != nil {
			if _, err := h.Read(); err != nil {
				errs = append(errs, fmt.Errorf("codecs: %q: authorization_header: %w", name, err))
			}
		}
	}
	if c.TokenExchange != nil && c.Auth != nil {
		if _, err := c.TokenExchange.LoadKey(); err != nil {
			errs = append(errs, fmt.Errorf("token_exchange: private_key: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Parse returns the validated configuration in data, the contents of a YAML
// config file, for serving MCP over HTTP, with its relative file paths resolved
// against dir.
func Parse(data []byte, dir string) (*Config, error) {
	if hasTokenExchange(data) {
		return parseTokenExchange(data, dir, false)
	}
	return decode(data, dir, func(c *Config, _ *keyNodes) error { return errors.Join(c.validateHTTP(), nonStringRuleValues(data)) })
}

// ParseStdio returns the validated configuration in data, the contents of a
// YAML config file, for serving MCP over stdin and stdout, which must not have
// the keys that configure HTTP, with its relative file paths resolved against dir.
func ParseStdio(data []byte, dir string) (*Config, error) {
	if hasTokenExchange(data) {
		return parseTokenExchange(data, dir, true)
	}
	return decode(data, dir, func(_ *Config, k *keyNodes) error {
		return httpOnlyKeys(&k.settingsKeyNodes, namedNode{"auth", k.Auth}, namedNode{"authorization", k.Authorization})
	})
}

// hasTokenExchange reports whether data, the contents of a config file, has a top-level token_exchange key.
func hasTokenExchange(data []byte) bool {
	var doc struct {
		TokenExchange yaml.Node `yaml:"token_exchange"`
	}
	return yaml.Unmarshal(data, &doc) == nil && doc.TokenExchange.Kind != 0
}

// keyNodes holds the YAML nodes of the keys whose presence matters, even with
// no value, except a profile's tools and tools_deny, which decode reads from the
// authorization node. It also holds each workflow's input_schema, which decode
// decodes again to keep timestamps as written. A missing key's node has Kind 0.
type keyNodes struct {
	settingsKeyNodes `yaml:",inline"`
	Auth             yaml.Node `yaml:"auth"`
	Authorization    yaml.Node `yaml:"authorization"`
	Targets          []struct {
		APIKey                 yaml.Node          `yaml:"api_key"`
		TLS                    yaml.Node          `yaml:"tls"`
		PayloadRedactionServer yaml.Node          `yaml:"payload_redaction_server"`
		Workflows              []workflowKeyNodes `yaml:"workflows"`
	} `yaml:"targets"`
}

// settingsKeyNodes holds the nodes of the keys of Settings whose presence matters.
type settingsKeyNodes struct {
	Listen    yaml.Node `yaml:"listen"`
	ListenTLS yaml.Node `yaml:"listen_tls"`
	Codecs    map[string]struct {
		AuthorizationHeader yaml.Node `yaml:"authorization_header"`
		PassthroughHeaders  yaml.Node `yaml:"passthrough_headers"`
	} `yaml:"codecs"`
}

// workflowKeyNodes holds the YAML nodes of a workflow's keys, in the config or in a
// workflow file.
type workflowKeyNodes struct {
	File        yaml.Node `yaml:"file"`
	Type        yaml.Node `yaml:"type"`
	TaskQueue   yaml.Node `yaml:"task_queue"`
	Description yaml.Node `yaml:"description"`
	InputSchema yaml.Node `yaml:"input_schema"`
}

// decode decodes data, resolves its relative file paths against dir, and
// validates it with validate and validateTargets.
func decode(data []byte, dir string, validate func(*Config, *keyNodes) error) (*Config, error) {
	var cfg Config
	// A key with no value decodes to nil; validate it as empty rather than ignore it.
	var keys keyNodes
	if err := decodeYAML("config", data, &cfg, &keys); err != nil {
		return nil, err
	}
	cfg.resolvePaths(dir)
	if err := cfg.emptyPresentSections(&keys.settingsKeyNodes); err != nil {
		return nil, err
	}
	emptyIfPresent(&cfg.Auth, keys.Auth)
	emptyIfPresent(&cfg.Authorization, keys.Authorization)
	var authorization struct {
		Profiles map[string]struct {
			Tools     yaml.Node `yaml:"tools"`
			ToolsDeny yaml.Node `yaml:"tools_deny"`
		} `yaml:"profiles"`
	}
	if err := keys.Authorization.Decode(&authorization); err != nil {
		return nil, err
	}
	for name, k := range authorization.Profiles {
		p := cfg.Authorization.Profiles[name]
		emptyListIfPresent(&p.Tools, k.Tools)
		emptyListIfPresent(&p.ToolsDeny, k.ToolsDeny)
		cfg.Authorization.Profiles[name] = p
	}
	var blankRedaction []error
	for i, t := range keys.Targets {
		emptyIfPresent(&cfg.Targets[i].APIKey, t.APIKey)
		emptyIfPresent(&cfg.Targets[i].TLS, t.TLS)
		if t.PayloadRedactionServer.Kind != 0 && cfg.Targets[i].PayloadRedactionServer == "" {
			blankRedaction = append(blankRedaction, fmt.Errorf("targets[%d]: payload_redaction_server is empty", i))
		}
		if err := decodeWorkflows(fmt.Sprintf("targets[%d]", i), dir, cfg.Targets[i].Workflows, t.Workflows); err != nil {
			return nil, err
		}
	}
	if err := errors.Join(validate(&cfg, &keys), cfg.Settings.validate(), cfg.validateTargets(), errors.Join(blankRedaction...)); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// parseTokenExchange returns the validated configuration in data, the contents of a token exchange config file, with
// its relative file paths resolved against dir, for serving MCP over stdin and stdout if stdio is set, and otherwise
// over HTTP.
func parseTokenExchange(data []byte, dir string, stdio bool) (*Config, error) {
	var f tokenExchangeFile
	var keys struct {
		settingsKeyNodes `yaml:",inline"`
		TokenExchange    struct {
			Resource       yaml.Node `yaml:"resource"`
			RequiredScopes yaml.Node `yaml:"required_scopes"`
			ClientID       yaml.Node `yaml:"client_id"`
			PrivateKey     yaml.Node `yaml:"private_key"`
		} `yaml:"token_exchange"`
		Namespaces map[string]struct {
			PayloadRedactionServer yaml.Node          `yaml:"payload_redaction_server"`
			Workflows              []workflowKeyNodes `yaml:"workflows"`
		} `yaml:"namespaces"`
	}
	if err := decodeYAML("config", data, &f, &keys); err != nil {
		return nil, err
	}
	e := &f.TokenExchange
	f.resolvePaths(dir)
	resolve(dir, &e.PrivateKey.File)
	if err := f.emptyPresentSections(&keys.settingsKeyNodes); err != nil {
		return nil, err
	}
	cfg := &Config{Settings: f.Settings, TokenExchange: e}
	var errs []error
	if stdio {
		// The server signs in itself rather than exchanging the access tokens of HTTP callers.
		k := keys.TokenExchange
		errs = append(errs, httpOnlyKeys(&keys.settingsKeyNodes, namedNode{"token_exchange: resource", k.Resource}, namedNode{"token_exchange: required_scopes", k.RequiredScopes},
			namedNode{"token_exchange: client_id", k.ClientID}, namedNode{"token_exchange: private_key", k.PrivateKey}))
	} else {
		cfg.Auth = &Auth{Resource: e.Resource, Issuer: TemporalCloudIssuer, Audience: e.Resource, RequiredScopes: e.RequiredScopes}
		errs = append(f.validateHTTP(true), cfg.Auth.validate("token_exchange")...)
		if strings.TrimSpace(e.ClientID) == "" {
			errs = append(errs, errors.New("token_exchange: client_id is required"))
		}
		if err := validateSecret("token_exchange: private_key", &e.PrivateKey); err != nil {
			errs = append(errs, err)
		}
	}
	var entries []aliased
	for _, id := range slices.Sorted(maps.Keys(f.Namespaces)) {
		n, label := f.Namespaces[id], fmt.Sprintf("namespaces: %q", id)
		if err := decodeWorkflows(label, dir, n.Workflows, keys.Namespaces[id].Workflows); err != nil {
			return nil, err
		}
		if keys.Namespaces[id].PayloadRedactionServer.Kind != 0 && n.PayloadRedactionServer == "" {
			errs = append(errs, fmt.Errorf("%s: payload_redaction_server is empty", label))
		}
		cfg.Targets = append(cfg.Targets, Target{Name: id, Address: n.Address, Namespace: id, TargetSettings: n.TargetSettings})
		if !NamespaceID.MatchString(id) {
			errs = append(errs, fmt.Errorf("%s: not a namespace ID, which is the namespace's name, a dot and its account ID, such as payments-prod.a1b2c", label))
		}
		for _, alias := range n.Aliases {
			if NamespaceID.MatchString(foldASCII(alias)) {
				errs = append(errs, fmt.Errorf("%s: alias %q has the form of a namespace ID when case is ignored, so tool calls could confuse it with the namespace that has that ID", label, alias))
			}
		}
		if n.Address != "" {
			if err := validateAddress(n.Address); err != nil {
				errs = append(errs, fmt.Errorf("%s: address: %w", label, err))
			}
		}
		errs = append(errs, n.validate(label, f.Codecs)...)
		// name is empty, since an alias equal ignoring case to a name with the form of a namespace ID is already an error.
		entries = append(entries, aliased{label, "this namespace", "", n.Aliases})
	}
	if err := errors.Join(append(append(errs, aliasConflicts(entries)...), f.Settings.validate())...); err != nil {
		return nil, err
	}
	return cfg, nil
}

// emptyPresentSections sets the sections of s whose keys k has with no value to empty ones.
func (s *Settings) emptyPresentSections(k *settingsKeyNodes) error {
	emptyIfPresent(&s.ListenTLS, k.ListenTLS)
	for name, c := range k.Codecs {
		codec := s.Codecs[name]
		emptyIfPresent(&codec.AuthorizationHeader, c.AuthorizationHeader)
		emptyListIfPresent(&codec.PassthroughHeaders, c.PassthroughHeaders)
		var headers []struct {
			SendAs yaml.Node `yaml:"send_as"`
		}
		if err := c.PassthroughHeaders.Decode(&headers); err != nil {
			return err
		}
		for i, h := range headers {
			emptyIfPresent(&codec.PassthroughHeaders[i].SendAs, h.SendAs)
		}
		s.Codecs[name] = codec
	}
	return nil
}

// decodeWorkflows reads each workflow's file, if it has one, with its relative path resolved against dir, and decodes
// each input_schema again from keys, the workflows' key nodes, to keep its timestamps as written. label names the
// workflows' target or namespace in errors.
func decodeWorkflows(label, dir string, workflows []Workflow, keys []workflowKeyNodes) error {
	for k, w := range keys {
		resolve(dir, &workflows[k].File)
		if w.File.Kind != 0 {
			label := fmt.Sprintf("%s: workflows[%d]: file", label, k)
			if w.Type.Kind != 0 || w.TaskQueue.Kind != 0 || w.Description.Kind != 0 || w.InputSchema.Kind != 0 {
				return fmt.Errorf("%s: not allowed with other fields, which go in the file", label)
			}
			if workflows[k].File == "" {
				return fmt.Errorf("%s is empty", label)
			}
			var err error
			if w, err = workflows[k].readFile(); err != nil {
				return fmt.Errorf("%s: %w", label, err)
			}
		}
		timestampsAsWritten(&w.InputSchema)
		if err := w.InputSchema.Decode(&workflows[k].InputSchema); err != nil {
			return err
		}
	}
	return nil
}

// resolve joins dir to each of paths that is relative.
func resolve(dir string, paths ...*string) {
	for _, p := range paths {
		if *p != "" && !filepath.IsAbs(*p) {
			*p = filepath.Join(dir, *p)
		}
	}
}

// resolvePaths joins dir to each relative file path in c but its workflows', which decodeWorkflows resolves.
func (c *Config) resolvePaths(dir string) {
	c.Settings.resolvePaths(dir)
	for i := range c.Targets {
		t := &c.Targets[i]
		if t.APIKey != nil {
			resolve(dir, &t.APIKey.File)
		}
		if t.TLS != nil {
			resolve(dir, &t.TLS.CertFile, &t.TLS.KeyFile)
		}
	}
}

// resolvePaths joins dir to each relative file path in s.
func (s *Settings) resolvePaths(dir string) {
	resolve(dir, &s.AuditLogFile, &s.ErrorLogFile)
	if s.ListenTLS != nil {
		resolve(dir, &s.ListenTLS.CertFile, &s.ListenTLS.KeyFile)
	}
	for _, codec := range s.Codecs {
		if codec.AuthorizationHeader != nil {
			resolve(dir, &codec.AuthorizationHeader.File)
		}
	}
}

// decodeYAML decodes the one YAML document in data into v, rejecting keys that v
// has no field for, and into nodes, and calls data name in its errors.
func decodeYAML(name string, data []byte, v, nodes any) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("%s is empty", name)
		}
		return err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%s must contain exactly one YAML document", name)
	}
	return yaml.Unmarshal(data, nodes)
}

func nonStringRuleValues(data []byte) error {
	var doc struct {
		Authorization struct {
			Rules []struct {
				ClaimValue yaml.Node `yaml:"claim_value"`
			}
		}
	}
	if yaml.Unmarshal(data, &doc) != nil {
		return nil
	}
	var errs []error
	for i, r := range doc.Authorization.Rules {
		if v := r.ClaimValue; v.Kind == yaml.ScalarNode && v.ShortTag() != "!!str" && v.ShortTag() != "!!null" {
			errs = append(errs, fmt.Errorf("authorization: rules[%d]: claim_value: %s is not a string, and rules match only string claim values; quote it to match the string %q", i, v.Value, v.Value))
		}
	}
	return errors.Join(errs...)
}

// timestampsAsWritten makes each scalar in n that YAML reads as a timestamp, such
// as an unquoted date, decode as the string it is written as, not as a time that
// JSON would show in another format.
func timestampsAsWritten(n *yaml.Node) {
	if n.Kind == yaml.ScalarNode && n.ShortTag() == "!!timestamp" {
		n.Tag = "!!str"
	}
	for _, c := range n.Content {
		timestampsAsWritten(c)
	}
}

func emptyIfPresent[T any](section **T, key yaml.Node) {
	if *section == nil && key.Kind != 0 {
		*section = new(T)
	}
}

func emptyListIfPresent[T any](list *[]T, key yaml.Node) {
	if *list == nil && key.Kind != 0 {
		*list = []T{}
	}
}

// A namedNode is a key's YAML node, with the name that errors give the key.
type namedNode struct {
	name string
	node yaml.Node
}

// httpOnlyKeys rejects listen, listen_tls, the codecs' passthrough_headers, which
// copy headers of HTTP requests, and the keys in more; serving MCP over stdio has
// no use for any of them.
func httpOnlyKeys(k *settingsKeyNodes, more ...namedNode) error {
	var keys []string
	for _, key := range append([]namedNode{{"listen", k.Listen}, {"listen_tls", k.ListenTLS}}, more...) {
		if key.node.Kind != 0 {
			keys = append(keys, key.name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(k.Codecs)) {
		if k.Codecs[name].PassthroughHeaders.Kind != 0 {
			keys = append(keys, fmt.Sprintf("codecs: %q: passthrough_headers", name))
		}
	}
	if len(keys) > 0 {
		return fmt.Errorf("%s: not allowed with --stdio, which serves MCP over stdin and stdout rather than HTTP; remove them, or run without --stdio", strings.Join(keys, ", "))
	}
	return nil
}

// validateHTTP validates the sections that configure HTTP.
func (c *Config) validateHTTP() error {
	errs := c.Settings.validateHTTP(c.Auth != nil)
	if c.Auth != nil {
		errs = append(errs, c.Auth.validate("auth")...)
		if strings.TrimSpace(c.Auth.Audience) == "" {
			errs = append(errs, errors.New("auth: audience is required"))
		}
	}
	switch {
	case c.Auth != nil && c.Authorization == nil:
		errs = append(errs, errors.New("authorization: required with an auth section"))
	case c.Auth == nil && c.Authorization != nil:
		errs = append(errs, errors.New("authorization: not allowed without an auth section, whose access tokens carry the claims that rules match"))
	case c.Authorization != nil:
		errs = append(errs, c.Authorization.validate(c)...)
	}
	return errors.Join(errs...)
}

// validateHTTP validates the settings that configure HTTP, for a config that authenticates callers or not.
func (s *Settings) validateHTTP(authenticated bool) []error {
	var errs []error
	if err := validateListen(s.Listen, authenticated); err != nil {
		errs = append(errs, err)
	}
	if err := validateCertificate("listen_tls", s.ListenTLS); err != nil {
		errs = append(errs, err)
	}
	return errs
}

// validate validates the settings other than those that configure HTTP.
func (s *Settings) validate() error {
	var errs []error
	if s.ShutdownTimeout < 0 {
		errs = append(errs, fmt.Errorf("shutdown_timeout: %s is negative", s.ShutdownTimeout))
	}
	for _, name := range slices.Sorted(maps.Keys(s.Codecs)) {
		codec, label := s.Codecs[name], fmt.Sprintf("codecs: %q", name)
		if err := validateURL(label+": endpoint", codec.Endpoint, true, codec.AllowPlainHTTP); err != nil {
			errs = append(errs, err)
		}
		if err := validateSecret(label+": authorization_header", codec.AuthorizationHeader); err != nil {
			errs = append(errs, err)
		}
		errs = append(errs, codec.validatePassthroughHeaders(label+": passthrough_headers")...)
	}
	return errors.Join(errs...)
}

// validateTargets validates the targets.
func (c *Config) validateTargets() error {
	var errs []error
	if len(c.Targets) == 0 {
		errs = append(errs, errors.New("targets: at least one target is required"))
	}
	names := map[string]int{}
	entries := make([]aliased, len(c.Targets))
	for i, t := range c.Targets {
		label := fmt.Sprintf("targets[%d]", i)
		entries[i] = aliased{label, "this target", t.Name, t.Aliases}
		for _, f := range []struct{ name, value string }{{"name", t.Name}, {"description", t.Description}, {"address", t.Address}, {"namespace", t.Namespace}} {
			if strings.TrimSpace(f.value) == "" {
				errs = append(errs, fmt.Errorf("%s: %s is required", label, f.name))
			}
		}
		if strings.TrimSpace(t.Address) != "" {
			if err := validateAddress(t.Address); err != nil {
				errs = append(errs, fmt.Errorf("%s: address: %w", label, err))
			}
		}
		if strings.TrimSpace(t.Name) != "" {
			if j, ok := names[t.Name]; ok {
				errs = append(errs, fmt.Errorf("%s: name %q conflicts with the name of targets[%d]", label, t.Name, j))
			} else {
				names[t.Name] = i
			}
		}
		if err := validateSecret(label+": api_key", t.APIKey); err != nil {
			errs = append(errs, err)
		}
		if err := validateCertificate(label+": tls", t.TLS); err != nil {
			errs = append(errs, err)
		}
		if t.APIKey != nil && t.TLS != nil {
			errs = append(errs, fmt.Errorf("%s: at most one of api_key or tls is allowed", label))
		}
		if t.TLSServerName != "" && t.APIKey == nil && t.TLS == nil {
			errs = append(errs, fmt.Errorf("%s: tls_server_name: not allowed without api_key or tls, since with neither the server connects in plaintext", label))
		}
		if strings.TrimSpace(t.TLSServerName) != t.TLSServerName {
			errs = append(errs, fmt.Errorf("%s: tls_server_name: %q must not start or end with whitespace", label, t.TLSServerName))
		}
		if _, _, err := net.SplitHostPort(t.TLSServerName); err == nil {
			errs = append(errs, fmt.Errorf("%s: tls_server_name: %q must be a host name without a port", label, t.TLSServerName))
		}
		errs = append(errs, t.TargetSettings.validate(label, c.Codecs)...)
	}
	return errors.Join(append(errs, aliasConflicts(entries)...)...)
}

// validate validates the settings of the target or namespace that label names, whose codec must be one of codecs.
func (s *TargetSettings) validate(label string, codecs map[string]Codec) []error {
	var errs []error
	for k, alias := range s.Aliases {
		if strings.TrimSpace(alias) == "" {
			errs = append(errs, fmt.Errorf("%s: aliases[%d] is empty", label, k))
		}
	}
	switch s.PayloadHandling {
	case "", PayloadOmit, PayloadPassthrough, PayloadDecode:
	default:
		errs = append(errs, fmt.Errorf("%s: payload_handling: %q is not one of %s, %s or %s", label, s.PayloadHandling, PayloadOmit, PayloadPassthrough, PayloadDecode))
	}
	if _, ok := codecs[s.Codec]; s.Codec != "" && !ok {
		errs = append(errs, fmt.Errorf("%s: codec %q is not one of codecs", label, s.Codec))
	}
	if s.PayloadHandling == PayloadDecode && s.Codec == "" {
		errs = append(errs, fmt.Errorf("%s: codec is required with payload_handling %s", label, PayloadDecode))
	}
	if s.PayloadRedactionServer != "" {
		if err := validateURL(label+": payload_redaction_server", s.PayloadRedactionServer, false, false); err != nil {
			errs = append(errs, err)
		}
		if s.PayloadHandling == "" || s.PayloadHandling == PayloadOmit {
			errs = append(errs, fmt.Errorf("%s: payload_redaction_server requires payload_handling %s or %s", label, PayloadPassthrough, PayloadDecode))
		}
	}
	types := map[string]int{}
	for k, w := range s.Workflows {
		label := fmt.Sprintf("%s: workflows[%d]", label, k)
		if w.File != "" {
			label += ": file: " + w.File
		}
		if strings.TrimSpace(w.Type) == "" {
			errs = append(errs, fmt.Errorf("%s: type is required", label))
		} else if j, ok := types[w.Type]; ok {
			errs = append(errs, fmt.Errorf("%s: type %q conflicts with the type of workflows[%d]", label, w.Type, j))
		} else {
			types[w.Type] = k
		}
		if strings.TrimSpace(w.TaskQueue) == "" {
			errs = append(errs, fmt.Errorf("%s: task_queue is required", label))
		}
		for n, schema := range w.InputSchema {
			if _, err := json.Marshal(schema); err != nil {
				errs = append(errs, fmt.Errorf("%s: input_schema[%d] cannot be written as JSON; its map keys must be strings or integers, and its numbers finite: %w", label, n, err))
			}
		}
	}
	return errs
}

// aliased is a target or namespace with aliases: label names it in errors, self when the conflict is with itself, and
// name is the name no alias may equal, or empty if another check covers that.
type aliased struct {
	label, self, name string
	aliases           []string
}

// aliasConflicts reports each alias that equals, ignoring case, the name of any entry or an alias before it.
func aliasConflicts(entries []aliased) []error {
	var errs []error
	ref := func(from, to int) string {
		if from == to {
			return entries[from].self
		}
		return entries[to].label
	}
	type seenAlias struct {
		alias string
		entry int
	}
	var seen []seenAlias
	for i, e := range entries {
		for _, alias := range e.aliases {
			if strings.TrimSpace(alias) == "" {
				continue
			}
			for j, u := range entries {
				if strings.EqualFold(alias, u.name) {
					errs = append(errs, fmt.Errorf("%s: alias %q conflicts with name %q of %s; aliases are case-insensitive", e.label, alias, u.name, ref(i, j)))
					break
				}
			}
			for _, s := range seen {
				if strings.EqualFold(alias, s.alias) {
					errs = append(errs, fmt.Errorf("%s: alias %q conflicts with alias %q of %s; aliases are case-insensitive", e.label, alias, s.alias, ref(i, s.entry)))
					break
				}
			}
			seen = append(seen, seenAlias{alias, i})
		}
	}
	return errs
}

// reservedHeaders are the headers that the server or HTTP sets on a codec request
// itself, which no passthrough header may be named or sent as.
var reservedHeaders = []string{"Content-Type", "X-Namespace", "Host", "Content-Length", "Connection", "Keep-Alive", "Proxy-Connection", "Transfer-Encoding", "TE", "Trailer", "Upgrade"}

// headerNameProblem says why name cannot be a passthrough header's name or
// send_as, or returns "" if it can.
func headerNameProblem(name string) string {
	switch {
	case !httpguts.ValidHeaderFieldName(name):
		return "is not a valid HTTP header name"
	case slices.ContainsFunc(reservedHeaders, func(r string) bool { return strings.EqualFold(r, name) }):
		return "is not allowed, because the server or HTTP sets that header itself"
	}
	return ""
}

// validatePassthroughHeaders requires each header to have a name and an outgoing
// name that are valid, not reserved and not those of another header, a name other
// than Authorization, and an outgoing name other than Authorization when the codec
// has an authorization_header.
func (c *Codec) validatePassthroughHeaders(label string) []error {
	if c.PassthroughHeaders != nil && len(c.PassthroughHeaders) == 0 {
		return []error{fmt.Errorf("%s: at least one header is required", label)}
	}
	var errs []error
	for i, h := range c.PassthroughHeaders {
		label := fmt.Sprintf("%s[%d]", label, i)
		nameOK := false
		switch problem := headerNameProblem(h.Name); {
		case strings.TrimSpace(h.Name) == "":
			errs = append(errs, fmt.Errorf("%s: name is required", label))
		case problem != "":
			errs = append(errs, fmt.Errorf("%s: name %q %s", label, h.Name, problem))
		case strings.EqualFold(h.Name, "Authorization"):
			errs = append(errs, fmt.Errorf("%s: name %q is not allowed, because the server must not pass on the access token that MCP clients send in their Authorization header", label, h.Name))
		default:
			nameOK = true
		}
		outOK := nameOK
		if h.SendAs != nil {
			outOK = false
			switch problem := headerNameProblem(*h.SendAs); {
			case strings.TrimSpace(*h.SendAs) == "":
				errs = append(errs, fmt.Errorf("%s: send_as is empty; leave it out to send the header under its name", label))
			case problem != "":
				errs = append(errs, fmt.Errorf("%s: send_as %q %s", label, *h.SendAs, problem))
			case strings.EqualFold(*h.SendAs, "Authorization") && c.AuthorizationHeader != nil:
				errs = append(errs, fmt.Errorf("%s: send_as %q is not allowed with authorization_header, which sets that header", label, *h.SendAs))
			default:
				outOK = true
			}
		}
		for k, prev := range c.PassthroughHeaders[:i] {
			switch {
			case nameOK && strings.EqualFold(h.Name, prev.Name):
				errs = append(errs, fmt.Errorf("%s: name %q conflicts with name %q of passthrough_headers[%d]; header names are case-insensitive", label, h.Name, prev.Name, k))
			case outOK && strings.EqualFold(h.OutgoingName(), prev.OutgoingName()):
				errs = append(errs, fmt.Errorf("%s: %s %q conflicts with %s %q of passthrough_headers[%d]; header names are case-insensitive", label, h.outgoingField(), h.OutgoingName(), prev.outgoingField(), prev.OutgoingName(), k))
			}
		}
	}
	return errs
}

func (a *Authorization) validate(c *Config) []error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(a.Profiles)) {
		p, label := a.Profiles[name], fmt.Sprintf("authorization: profiles: %q", name)
		if p.Tools != nil && p.ToolsDeny != nil {
			errs = append(errs, fmt.Errorf("%s: at most one of tools or tools_deny is allowed", label))
		}
		for _, f := range []struct {
			name  string
			tools []string
		}{{"tools", p.Tools}, {"tools_deny", p.ToolsDeny}} {
			if f.tools != nil && len(f.tools) == 0 {
				errs = append(errs, fmt.Errorf("%s: %s: at least one tool is required", label, f.name))
			}
		}
		if len(p.Targets) == 0 {
			errs = append(errs, fmt.Errorf("%s: targets: at least one target is required", label))
		}
		for k, target := range p.Targets {
			if !slices.ContainsFunc(c.Targets, func(t Target) bool { return t.Name == target }) {
				errs = append(errs, fmt.Errorf("%s: targets[%d]: unknown target %q; profiles name targets by name, not alias", label, k, target))
			}
		}
		for k, workflowType := range p.Workflows {
			declared := slices.ContainsFunc(c.Targets, func(t Target) bool {
				return slices.Contains(p.Targets, t.Name) && slices.ContainsFunc(t.Workflows, func(w Workflow) bool { return w.Type == workflowType })
			})
			if !declared {
				errs = append(errs, fmt.Errorf("%s: workflows[%d]: workflow type %q is not in the workflows of any of the profile's targets", label, k, workflowType))
			}
		}
	}
	if len(a.Rules) == 0 {
		errs = append(errs, errors.New("authorization: rules: at least one rule is required"))
	}
	for i, r := range a.Rules {
		label := fmt.Sprintf("authorization: rules[%d]", i)
		if strings.TrimSpace(r.ClaimName) == "" {
			errs = append(errs, fmt.Errorf("%s: claim_name is required", label))
		} else if r.ClaimName != strings.TrimSpace(r.ClaimName) {
			errs = append(errs, fmt.Errorf("%s: claim_name %q has leading or trailing whitespace, which no claim name matches", label, r.ClaimName))
		}
		if r.ClaimValue == "" {
			errs = append(errs, fmt.Errorf("%s: claim_value is required", label))
		} else if (r.ClaimName == "scope" || r.ClaimName == "scp") && strings.Contains(r.ClaimValue, " ") {
			errs = append(errs, fmt.Errorf("%s: claim_value %q contains a space, which no %s entry does; write one scope per rule", label, r.ClaimValue, r.ClaimName))
		}
		if r.Profile == "" {
			errs = append(errs, fmt.Errorf("%s: profile is required", label))
		} else if _, ok := a.Profiles[r.Profile]; !ok {
			errs = append(errs, fmt.Errorf("%s: profile %q is not one of authorization: profiles", label, r.Profile))
		}
	}
	return errs
}

// Lookup returns the target whose name is exactly name or that has an alias equal to name ignoring case.
func (c *Config) Lookup(name string) (*Target, bool) {
	for i := range c.Targets {
		if c.Targets[i].Name == name {
			return &c.Targets[i], true
		}
	}
	for i, t := range c.Targets {
		for _, alias := range t.Aliases {
			if strings.EqualFold(alias, name) {
				return &c.Targets[i], true
			}
		}
	}
	return nil, false
}

func validateListen(listen string, authenticated bool) error {
	if listen == "" {
		return errors.New("listen is required")
	}
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	if authenticated {
		return nil
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || !addr.IsLoopback() {
		return fmt.Errorf("listen: host %q must be a loopback IP address such as 127.0.0.1 or ::1, because the config has no auth section", host)
	}
	return nil
}

// validateAddress requires address to be host:port, optionally after a dns:///
// prefix, with a host and a port from 1 to 65535.
func validateAddress(address string) error {
	host, port, err := net.SplitHostPort(strings.TrimPrefix(address, "dns:///"))
	if err != nil {
		return fmt.Errorf("%w; it must be host:port, with a host and a port from 1 to 65535", err)
	}
	if host == "" || !validPort(port) {
		return fmt.Errorf("%q must be host:port, with a host and a port from 1 to 65535", address)
	}
	return nil
}

func validPort(s string) bool {
	n, err := strconv.ParseUint(s, 10, 16)
	return err == nil && n != 0
}

// validate validates a, the section that label names.
func (a *Auth) validate(label string) []error {
	var errs []error
	if err := validateURL(label+": resource", a.Resource, false, false); err != nil {
		errs = append(errs, err)
	}
	if err := validateURL(label+": issuer", a.Issuer, false, false); err != nil {
		errs = append(errs, err)
	}
	if a.AuthorizationServer != "" {
		if err := validateURL(label+": authorization_server", a.AuthorizationServer, false, false); err != nil {
			errs = append(errs, err)
		}
	}
	if len(a.RequiredScopes) == 0 {
		errs = append(errs, fmt.Errorf("%s: required_scopes: at least one scope is required; use your API's scope as it appears in the scope or scp claim of a decoded access token", label))
	}
	for _, f := range []struct {
		name   string
		scopes []string
	}{{"required_scopes", a.RequiredScopes}, {"scopes_supported", a.ScopesSupported}} {
		for i, s := range f.scopes {
			if s == "" || strings.ContainsFunc(s, func(r rune) bool { return r <= ' ' || r == '"' || r == '\\' || r > '~' }) {
				errs = append(errs, fmt.Errorf(`%s: %s[%d]: %q is not a scope; scopes are non-empty and contain only printable ASCII characters other than space, " and \`, label, f.name, i, s))
			}
		}
	}
	return errs
}

func validateCertificate(label string, c *Certificate) error {
	if c != nil && (c.CertFile == "" || c.KeyFile == "") {
		return fmt.Errorf("%s: cert_file and key_file are both required", label)
	}
	return nil
}

func validateSecret(label string, s *Secret) error {
	if s != nil && (s.Env == "") == (s.File == "") {
		return fmt.Errorf("%s: exactly one of env or file is required", label)
	}
	return nil
}

// validateURL requires value to be an https URL, or an http one for a loopback host or
// with allowPlainHTTP, with a host and no user info, query or fragment. A codec
// endpoint's {namespace} placeholder parses as a namespace.
func validateURL(label, value string, codecEndpoint, allowPlainHTTP bool) error {
	if value == "" {
		return fmt.Errorf("%s is required", label)
	}
	parsed := value
	if codecEndpoint {
		parsed = strings.ReplaceAll(value, "{namespace}", "namespace")
	}
	u, err := url.Parse(parsed)
	if err != nil || u.Scheme != "https" && (u.Scheme != "http" || !allowPlainHTTP && !LoopbackHost(u.Hostname())) || u.Host == "" || u.User != nil || strings.ContainsAny(value, "?#") {
		scheme := "an https URL (http only for a loopback host)"
		if codecEndpoint {
			scheme = "an https URL (http only for a loopback host, or for any host with allow_plain_http: true)"
		}
		return fmt.Errorf("%s: %q must be %s with a host and no user info, query or fragment", label, value, scheme)
	}
	return nil
}

// LoopbackHost reports whether host is localhost or a loopback IP address.
func LoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}
