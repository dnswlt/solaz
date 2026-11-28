package solace

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"solace.dev/go/messaging"
	solacemsg "solace.dev/go/messaging/pkg/solace"
	"solace.dev/go/messaging/pkg/solace/config"
)

// Config is the top-level structure of the solaz config file
// (default: ~/.solaz.conf, JSON-encoded). It holds a list of named
// broker profiles, the named proto sets they refer to, and named topic
// sets that --topic @NAME expands to.
type Config struct {
	ProtoSets map[string]ProtoSet `json:"proto_sets"`
	TopicSets map[string][]string `json:"topic_sets"`
	Profiles  []Profile           `json:"profiles"`
}

// ProtoSet is a named schema: the .proto source roots to compile and the
// topic→type mappings for the messages they define. Profiles refer to a
// set by name via Profile.ProtoSet, so one schema can be shared by many
// broker environments.
type ProtoSet struct {
	Paths []string `json:"paths"` // directories searched for .proto files

	// TopicTypes maps a Solace topic subscription pattern (with `*` as
	// a single-level wildcard or a prefix wildcard within a level — e.g.
	// `d-*` — and `>` as a multi-level trailing wildcard) to a
	// fully-qualified protobuf message type. At decode time the
	// `print` command matches each message's concrete destination
	// against these patterns; the most specific match wins. An entry
	// here takes precedence over the message's application_message_type
	// header, but is overridden by an explicit --proto-type flag.
	TopicTypes map[string]string `json:"topic_types"`
}

// Authentication scheme identifiers used in Profile.AuthScheme.
const (
	AuthSchemeClientCert = "client_cert"
	AuthSchemeBasic      = "basic"
)

// Profile holds the connection settings for a single Solace broker.
type Profile struct {
	Name string `json:"name"` // unique within the config
	Host string `json:"host"` // e.g. "tcps://broker.example.com:55443"
	VPN  string `json:"vpn"`  // message VPN name
	// AuthScheme selects how to authenticate to the broker. Supported
	// values: "client_cert", "basic". If empty, the scheme is derived
	// from which auth-specific fields are populated; an ambiguous
	// combination (or no auth fields at all) requires this to be set
	// explicitly.
	AuthScheme         string `json:"auth_scheme"`
	ClientCertFile     string `json:"client_cert_file"`     // PEM-encoded client cert
	ClientKeyFile      string `json:"client_key_file"`      // PEM-encoded private key
	ClientKeyPass      string `json:"client_key_pass"`      // optional password for encrypted key
	ClientCertUserName string `json:"client_cert_username"` // optional username for client-certificate auth
	BasicUsername      string `json:"basic_username"`       // username for basic auth
	BasicPassword      string `json:"basic_password"`       // password for basic auth (use ${VAR} + .vars)
	TrustStoreDir      string `json:"trust_store_dir"`      // dir with CA certs to trust
	ClientName         string `json:"client_name"`          // optional client name
	InsecureSkipVerify bool   `json:"insecure_skip_verify"` // dev-only: disable broker cert validation
	ProtoSet           string `json:"proto_set"`            // optional name of an entry in Config.ProtoSets

	// ProtoPaths and TopicTypes are copied from the referenced proto set
	// by SelectProfile. They are not read from JSON: a profile must go
	// through proto_set.
	ProtoPaths []string          `json:"-"`
	TopicTypes map[string]string `json:"-"`
	// TopicSets is copied from Config.TopicSets by SelectProfile.
	TopicSets map[string][]string `json:"-"`
}

// LoadVarsFile reads a simple `key=value` file used as a default source of
// --var template substitutions. Empty lines and lines whose first non-space
// character is `#` are ignored. Whitespace around the key and value is
// trimmed. A missing file is not an error — the function returns (nil, nil).
func LoadVarsFile(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	vars := map[string]string{}
	scanner := bufio.NewScanner(f)
	lineno := 0
	for scanner.Scan() {
		lineno++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("%s:%d: missing '=' in line", path, lineno)
		}
		k = strings.TrimSpace(k)
		if k == "" {
			return nil, fmt.Errorf("%s:%d: empty key", path, lineno)
		}
		vars[k] = strings.TrimSpace(v)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return vars, nil
}

// VarsPath returns the vars-file path that pairs with configPath:
// it swaps the path's extension for `.vars` (so `foo.conf` → `foo.vars`).
// If configPath has no extension, `.vars` is appended.
func VarsPath(configPath string) string {
	return strings.TrimSuffix(configPath, filepath.Ext(configPath)) + ".vars"
}

// TypesPath returns the types-file path that pairs with configPath:
// it swaps the extension for `.types` (so `foo.conf` → `foo.types`).
// The `.types` file is the auto-managed companion of the broker profile,
// populated by `learn-types` with one `topic=fully.qualified.proto.Type`
// entry per line.
func TypesPath(configPath string) string {
	return strings.TrimSuffix(configPath, filepath.Ext(configPath)) + ".types"
}

// LoadTypesFile reads a `topic=type` mapping file produced by `learn-types`.
// Syntax is identical to the .vars file (one entry per line, `#` comments
// and blank lines ignored, `=` separator); a missing file is not an error.
func LoadTypesFile(path string) (map[string]string, error) {
	return LoadVarsFile(path)
}

// WriteTypesFile atomically writes updates into path's `.types` file,
// preserving any entries that are already present and not in updates.
// Entries in updates overwrite matching keys. The file is written through
// a sibling temp file and renamed into place, so an interrupted run does
// not leave a partial file. A leading header comment records the
// auto-generated nature of the file.
func WriteTypesFile(path string, updates map[string]string) error {
	existing, err := LoadTypesFile(path)
	if err != nil {
		return err
	}
	merged := make(map[string]string, len(existing)+len(updates))
	maps.Copy(merged, existing)
	maps.Copy(merged, updates)

	keys := slices.Collect(maps.Keys(merged))
	slices.Sort(keys)

	var buf bytes.Buffer
	fmt.Fprintln(&buf, "# auto-generated by solaz learn-types; manual edits may be overwritten.")
	fmt.Fprintln(&buf, "# delete an entry and re-run learn-types to re-learn it.")
	for _, k := range keys {
		fmt.Fprintf(&buf, "%s=%s\n", k, merged[k])
	}

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp.*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(buf.Bytes()); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func DefaultConfigPath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ".solaz.conf"
	}
	return filepath.Join(home, ".solaz.conf")
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// Unknown keys are an error so that typos, and fields that have
	// moved (e.g. proto_paths into proto_sets), fail loudly instead of
	// being silently ignored.
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	// Decode stops after the first value; reject trailing content the
	// way json.Unmarshal would.
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("parsing %s: unexpected data after top-level object", path)
	}
	if len(c.Profiles) == 0 {
		return nil, fmt.Errorf("%s: no profiles defined", path)
	}
	for name, s := range c.ProtoSets {
		if len(s.Paths) == 0 {
			return nil, fmt.Errorf("%s: proto set %q has no paths", path, name)
		}
	}
	for name, topics := range c.TopicSets {
		if len(topics) == 0 {
			return nil, fmt.Errorf("%s: topic set %q has no topics", path, name)
		}
		for _, t := range topics {
			if t == "" || strings.HasPrefix(t, "@") {
				return nil, fmt.Errorf("%s: topic set %q: invalid topic %q", path, name, t)
			}
		}
	}
	seen := map[string]bool{}
	for i, p := range c.Profiles {
		if p.Name == "" {
			return nil, fmt.Errorf("%s: profile #%d has no name", path, i)
		}
		if seen[p.Name] {
			return nil, fmt.Errorf("%s: duplicate profile name %q", path, p.Name)
		}
		seen[p.Name] = true
		if _, ok := c.ProtoSets[p.ProtoSet]; p.ProtoSet != "" && !ok {
			return nil, fmt.Errorf("%s: profile %q: unknown proto_set %q (available: %s)", path, p.Name, p.ProtoSet, protoSetNames(&c))
		}
	}
	return &c, nil
}

// SelectProfile picks a profile by name, or falls back to the first
// profile if no name is given. The returned profile is a copy with
// ProtoPaths and TopicTypes filled in from its proto set, so callers
// may mutate it (e.g. via ExpandProfile) without affecting c.
func SelectProfile(c *Config, name, configPath string) (*Profile, error) {
	idx := 0
	if name != "" {
		idx = slices.IndexFunc(c.Profiles, func(p Profile) bool { return p.Name == name })
		if idx < 0 {
			return nil, fmt.Errorf("profile %q not found in %s (available: %s)", name, configPath, ProfileNames(c))
		}
	}
	p := c.Profiles[idx]
	if p.ProtoSet != "" {
		s := c.ProtoSets[p.ProtoSet] // existence checked by LoadConfig
		p.ProtoPaths = slices.Clone(s.Paths)
		p.TopicTypes = maps.Clone(s.TopicTypes)
	}
	p.TopicSets = c.TopicSets
	return &p, nil
}

// ExpandTopics replaces each `@NAME` entry in topics by the patterns of
// topic set NAME. Plain patterns pass through, and so does an `@NAME`
// with no matching set (Solace topics may start with `@`); such names
// are returned in unknown so the caller can warn about likely typos.
// Duplicates are dropped, keeping the first occurrence.
func ExpandTopics(topics []string, sets map[string][]string) (expanded, unknown []string) {
	seen := map[string]bool{}
	add := func(t string) {
		if !seen[t] {
			seen[t] = true
			expanded = append(expanded, t)
		}
	}
	for _, t := range topics {
		name, ok := strings.CutPrefix(t, "@")
		if !ok {
			add(t)
			continue
		}
		set, ok := sets[name]
		if !ok {
			unknown = append(unknown, name)
			add(t)
			continue
		}
		for _, st := range set {
			add(st)
		}
	}
	return expanded, unknown
}

// TopicSetNames returns the sorted topic set names for messages.
func TopicSetNames(sets map[string][]string) string {
	if len(sets) == 0 {
		return "none defined"
	}
	return strings.Join(slices.Sorted(maps.Keys(sets)), ", ")
}

func protoSetNames(c *Config) string {
	if len(c.ProtoSets) == 0 {
		return "none defined"
	}
	return strings.Join(slices.Sorted(maps.Keys(c.ProtoSets)), ", ")
}

func ValidateProfile(p *Profile, configPath string) error {
	if p.Host == "" || p.VPN == "" {
		return fmt.Errorf("%s: profile %q: host and vpn are required", configPath, p.Name)
	}
	scheme, err := resolveAuthScheme(p)
	if err != nil {
		return fmt.Errorf("%s: profile %q: %v", configPath, p.Name, err)
	}
	switch scheme {
	case AuthSchemeClientCert:
		if p.ClientCertFile == "" || p.ClientKeyFile == "" {
			return fmt.Errorf("%s: profile %q: client_cert_file and client_key_file are required for auth_scheme=%s", configPath, p.Name, AuthSchemeClientCert)
		}
	case AuthSchemeBasic:
		if p.BasicUsername == "" || p.BasicPassword == "" {
			return fmt.Errorf("%s: profile %q: basic_username and basic_password are required for auth_scheme=%s", configPath, p.Name, AuthSchemeBasic)
		}
	}
	return nil
}

// resolveAuthScheme returns the authentication scheme to use for p.
// When AuthScheme is set explicitly it is validated and returned. When
// it is empty the scheme is derived from which auth-specific fields
// are populated: client-certificate fields imply client_cert, basic-
// auth fields imply basic. Populating fields from both groups (or from
// neither) is ambiguous and surfaces a clear error so the user sets
// auth_scheme explicitly. Other validation (required-field presence)
// happens in ValidateProfile.
func resolveAuthScheme(p *Profile) (string, error) {
	if p.AuthScheme != "" {
		switch p.AuthScheme {
		case AuthSchemeClientCert, AuthSchemeBasic:
			return p.AuthScheme, nil
		default:
			return "", fmt.Errorf("unknown auth_scheme %q (valid: %s, %s)",
				p.AuthScheme, AuthSchemeClientCert, AuthSchemeBasic)
		}
	}
	certClaimed := p.ClientCertFile != "" || p.ClientKeyFile != "" ||
		p.ClientKeyPass != "" || p.ClientCertUserName != ""
	basicClaimed := p.BasicUsername != "" || p.BasicPassword != ""
	switch {
	case certClaimed && basicClaimed:
		return "", errors.New("auth_scheme must be set: both client-certificate and basic-auth fields are populated")
	case certClaimed:
		return AuthSchemeClientCert, nil
	case basicClaimed:
		return AuthSchemeBasic, nil
	default:
		return "", errors.New("auth_scheme must be set: no auth fields populated")
	}
}

// ExpandProfile substitutes ${var} / $var placeholders in every string
// field of p using vars. Unresolved placeholders cause an error listing
// the missing names.
func ExpandProfile(p *Profile, vars map[string]string) error {
	var missing []string
	seen := map[string]bool{}
	mapper := func(key string) string {
		if v, ok := vars[key]; ok {
			return v
		}
		if !seen[key] {
			seen[key] = true
			missing = append(missing, key)
		}
		return ""
	}
	fields := []*string{
		&p.Name, &p.Host, &p.VPN, &p.AuthScheme,
		&p.ClientCertFile, &p.ClientKeyFile, &p.ClientKeyPass,
		&p.ClientCertUserName,
		&p.BasicUsername, &p.BasicPassword,
		&p.TrustStoreDir, &p.ClientName,
	}
	for _, f := range fields {
		*f = os.Expand(*f, mapper)
	}
	for i, f := range p.ProtoPaths {
		p.ProtoPaths[i] = os.Expand(f, mapper)
	}
	if len(p.TopicTypes) > 0 {
		expanded := make(map[string]string, len(p.TopicTypes))
		for k, v := range p.TopicTypes {
			expanded[os.Expand(k, mapper)] = os.Expand(v, mapper)
		}
		p.TopicTypes = expanded
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing template variables: %s", strings.Join(missing, ", "))
	}
	return nil
}

func ProfileNames(c *Config) string {
	names := make([]string, len(c.Profiles))
	for i, p := range c.Profiles {
		names[i] = p.Name
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

func BuildService(p *Profile) (solacemsg.MessagingService, error) {
	scheme, err := resolveAuthScheme(p)
	if err != nil {
		return nil, err
	}
	props := config.ServicePropertyMap{
		config.TransportLayerPropertyHost: p.Host,
		config.ServicePropertyVPNName:     p.VPN,
		// Off by default in the SDK; without it msg.GetTimeStamp() is
		// never set and ReceiveTimestamp is missing from headers output.
		config.ServicePropertyGenerateReceiveTimestamps: true,
	}
	switch scheme {
	case AuthSchemeClientCert:
		props[config.AuthenticationPropertyScheme] = config.AuthenticationSchemeClientCertificate
		props[config.AuthenticationPropertySchemeSSLClientCertFile] = p.ClientCertFile
		props[config.AuthenticationPropertySchemeSSLClientPrivateKeyFile] = p.ClientKeyFile
		if p.ClientKeyPass != "" {
			props[config.AuthenticationPropertySchemeClientCertPrivateKeyFilePassword] = p.ClientKeyPass
		}
		if p.ClientCertUserName != "" {
			props[config.AuthenticationPropertySchemeClientCertUserName] = p.ClientCertUserName
		}
	case AuthSchemeBasic:
		props[config.AuthenticationPropertyScheme] = config.AuthenticationSchemeBasic
		props[config.AuthenticationPropertySchemeBasicUserName] = p.BasicUsername
		props[config.AuthenticationPropertySchemeBasicPassword] = p.BasicPassword
	}
	if p.TrustStoreDir != "" && !p.InsecureSkipVerify {
		props[config.TransportLayerSecurityPropertyTrustStorePath] = p.TrustStoreDir
	}
	if p.ClientName != "" {
		props[config.ClientPropertyName] = p.ClientName
	}
	if p.InsecureSkipVerify {
		props[config.TransportLayerSecurityPropertyCertValidated] = false
		props[config.TransportLayerSecurityPropertyCertValidateServername] = false
	}

	return messaging.NewMessagingServiceBuilder().
		FromConfigurationProvider(props).
		Build()
}
