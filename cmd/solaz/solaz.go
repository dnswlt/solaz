package main

import (
	"flag"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/dnswlt/solaz/internal/solace"
	"github.com/dnswlt/solaz/internal/trace"
)

const usage = `Usage: %s <command> [flags]

Commands:
  headers       Print message headers and payload size
  print         Print message payloads as single-line JSON
  stats         Aggregate metrics across messages
  types         List protobuf message types known to the proto registry
  learn-types   Infer per-topic message types from live traffic and emit topic=type lines
  profiles      List profile names from the config file
`

// version is overridden at build time via -ldflags="-X main.version=...".
var version = "dev"

func fatalf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", a...)
	os.Exit(1)
}

// stringListFlag collects repeated flags into a slice.
type stringListFlag []string

func (s *stringListFlag) String() string {
	if s == nil {
		return ""
	}
	return strings.Join(*s, ",")
}

func (s *stringListFlag) Set(val string) error {
	*s = append(*s, val)
	return nil
}

// varsFlag collects repeated --var KEY=VALUE flags into a map.
type varsFlag struct{ m map[string]string }

func (v *varsFlag) String() string {
	if v == nil || len(v.m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(v.m))
	for k := range v.m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + v.m[k]
	}
	return strings.Join(parts, ",")
}

func (v *varsFlag) Set(s string) error {
	k, val, ok := strings.Cut(s, "=")
	if !ok || k == "" {
		return fmt.Errorf("invalid --var %q, want KEY=VALUE", s)
	}
	if v.m == nil {
		v.m = map[string]string{}
	}
	v.m[k] = val
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, usage, os.Args[0])
		os.Exit(1)
	}

	cmd := os.Args[1]
	if cmd == "-h" || cmd == "--help" {
		fmt.Fprintf(os.Stderr, usage, os.Args[0])
		os.Exit(0)
	}
	if cmd == "--version" || cmd == "-V" {
		fmt.Printf("solaz %s\n", version)
		os.Exit(0)
	}

	args := os.Args[2:]
	switch cmd {
	case "headers":
		runHeaders(args)
	case "print":
		runPrint(args)
	case "stats":
		runStats(args)
	case "types":
		runTypes(args)
	case "learn-types":
		runLearnTypes(args)
	case "profiles":
		runProfiles(args)
	default:
		fatalf("unknown command %q (expected 'headers', 'print', 'stats', 'types', 'learn-types', or 'profiles')", cmd)
	}
}

// loadProfile resolves a profile from --config / --profile / --var. Vars
// from the companion `.vars` file (default ~/.solaz.vars, or the --config
// path with its extension swapped) are merged in as a baseline; CLI --var
// flags override them. Topic→type mappings from the companion `.types`
// file are folded into profile.TopicTypes as a fallback: an entry already
// present in the proto set's topic_types wins (so manual config always
// overrides auto-learned values). When validate is true the connection
// fields required to reach a broker are also checked. The resolved
// configPath is returned alongside the profile so callers can derive
// sibling paths like .types without redoing the default-fallback logic.
func loadProfile(configPath, profileName string, vars map[string]string, validate bool) (*solace.Profile, string) {
	if configPath == "" {
		configPath = solace.DefaultConfigPath()
	}
	varsPath := solace.VarsPath(configPath)
	fileVars, err := solace.LoadVarsFile(varsPath)
	if err != nil {
		fatalf("vars: %v", err)
	}
	merged := make(map[string]string)
	maps.Copy(merged, fileVars)
	maps.Copy(merged, vars)

	cfg, err := solace.LoadConfig(configPath)
	if err != nil {
		fatalf("config: %v", err)
	}
	profile, err := solace.SelectProfile(cfg, profileName, configPath)
	if err != nil {
		fatalf("profile: %v", err)
	}
	if err := solace.ExpandProfile(profile, merged); err != nil {
		fatalf("profile %q: %v", profile.Name, err)
	}

	typesPath := solace.TypesPath(configPath)
	learned, err := solace.LoadTypesFile(typesPath)
	if err != nil {
		fatalf("types: %v", err)
	}
	if len(learned) > 0 {
		if profile.TopicTypes == nil {
			profile.TopicTypes = make(map[string]string, len(learned))
		}
		added := 0
		for k, v := range learned {
			if _, exists := profile.TopicTypes[k]; exists {
				continue
			}
			profile.TopicTypes[k] = v
			added++
		}
		trace.Debugf("loaded %d learned types from %s (%d added; %d shadowed by config)",
			len(learned), typesPath, added, len(learned)-added)
	}

	if validate {
		if err := solace.ValidateProfile(profile, configPath); err != nil {
			fatalf("profile: %v", err)
		}
	}
	trace.Debugf("loaded profile %q from %s (%d vars)", profile.Name, configPath, len(merged))
	return profile, configPath
}

// expandTopics resolves --topic @NAME entries against the config's
// topic_sets. An unknown @NAME is subscribed to literally, with a warning
// since it is more likely a typo than a topic starting with `@`.
func expandTopics(profile *solace.Profile, topics []string) []string {
	out, unknown := solace.ExpandTopics(topics, profile.TopicSets)
	for _, name := range unknown {
		trace.Warningf("no topic set %q (available: %s); subscribing to %q as a topic",
			name, solace.TopicSetNames(profile.TopicSets), "@"+name)
	}
	return out
}

// applyRunLimits resolves --count and --idle-timeout against --duration.
// When --duration is set, the run is time-bounded: --count and
// --idle-timeout default to 0 (no limit) unless passed explicitly, so a
// long run doesn't need a huge --count or abort on a quiet topic. count
// is nil for commands without a --count flag.
func applyRunLimits(fs *flag.FlagSet, duration time.Duration, count *int, idleTimeout *time.Duration) {
	if count != nil && *count < 0 {
		fatalf("--count must be >= 0")
	}
	if *idleTimeout < 0 {
		fatalf("--idle-timeout must be >= 0")
	}
	if duration <= 0 {
		return
	}
	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if count != nil && !explicit["count"] {
		*count = 0
	}
	if !explicit["idle-timeout"] {
		*idleTimeout = 0
	}
}

// runReceive builds a messaging service for the profile and runs the
// receive loop with the supplied options.
func runReceive(profile *solace.Profile, opts solace.ReceiveOptions) {
	svc, err := solace.BuildService(profile)
	if err != nil {
		fatalf("build messaging service: %v", err)
	}

	trace.Debugf("connecting to %s/%s", profile.Host, profile.VPN)

	if err := solace.Run(svc, opts); err != nil {
		fatalf("%v", err)
	}
}

func runHeaders(args []string) {
	var (
		configPath, profileName string
		idleTimeout, duration   time.Duration
		verbose                 bool
		vars                    = &varsFlag{}
		topics                  stringListFlag
	)
	fs := flag.NewFlagSet("headers", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "", "path to config file (default: ~/.solaz.conf)")
	fs.StringVar(&profileName, "profile", "", "profile name to use (defaults to the first profile in the config)")
	fs.DurationVar(&idleTimeout, "idle-timeout", 30*time.Second, "max time to wait for the next message; 0 waits indefinitely (implied by --duration)")
	fs.DurationVar(&duration, "duration", 0, "total time to receive messages before stopping (0 disables)")
	fs.BoolVar(&verbose, "verbose", false, "enable debug logging to stderr")
	fs.BoolVar(&verbose, "v", false, "shorthand for --verbose")
	fs.Var(vars, "var", "template variable KEY=VALUE; may be repeated. Expands ${KEY} placeholders in profile fields")
	fs.Var(&topics, "topic", "topic subscription pattern, or @NAME for a topic set from the config (required, may be repeated)")
	fs.Parse(args)
	trace.SetVerbose(verbose)
	applyRunLimits(fs, duration, nil, &idleTimeout)

	if len(topics) == 0 {
		fatalf("--topic is required")
	}
	profile, _ := loadProfile(configPath, profileName, vars.m, true)

	runReceive(profile, solace.ReceiveOptions{
		Topics:      expandTopics(profile, topics),
		IdleTimeout: idleTimeout,
		Duration:    duration,
		Mode:        "headers",
		Count:       1,
	})
}

func runPrint(args []string) {
	var (
		configPath, profileName       string
		idleTimeout, duration         time.Duration
		protoType                     string
		count                         int
		verbose, raw, envelope, infer bool
		vars                          = &varsFlag{}
		topics, protoPaths            stringListFlag
	)
	fs := flag.NewFlagSet("print", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "", "path to config file (default: ~/.solaz.conf)")
	fs.StringVar(&profileName, "profile", "", "profile name to use (defaults to the first profile in the config)")
	fs.DurationVar(&idleTimeout, "idle-timeout", 30*time.Second, "max time to wait for the next message; 0 waits indefinitely (implied by --duration)")
	fs.DurationVar(&duration, "duration", 0, "total time to receive messages before stopping (0 disables)")
	fs.StringVar(&protoType, "proto-type", "", "protobuf message type to use for decoding")
	fs.IntVar(&count, "count", 1, "number of messages to print; 0 means no limit (implied by --duration)")
	fs.BoolVar(&raw, "raw", false, "write payloads to stdout as raw bytes, bypassing content-type decoding")
	fs.BoolVar(&envelope, "envelope", false, "emit {headers, payload, payloadEncoding, ...} JSON envelopes; every message produces one record")
	fs.BoolVar(&infer, "infer", false, "heuristically infer the protobuf message type when no --proto-type, topic_types, or application_message_type is set")
	fs.BoolVar(&verbose, "verbose", false, "enable debug logging to stderr")
	fs.BoolVar(&verbose, "v", false, "shorthand for --verbose")
	fs.Var(vars, "var", "template variable KEY=VALUE; may be repeated. Expands ${KEY} placeholders in profile fields")
	fs.Var(&topics, "topic", "topic subscription pattern, or @NAME for a topic set from the config (required, may be repeated)")
	fs.Var(&protoPaths, "proto-path", "additional path to search for .proto files (may be repeated)")
	fs.Parse(args)
	trace.SetVerbose(verbose)
	applyRunLimits(fs, duration, &count, &idleTimeout)

	if len(topics) == 0 {
		fatalf("--topic is required")
	}
	if raw && protoType != "" {
		fatalf("--raw and --proto-type are mutually exclusive")
	}
	if infer && raw {
		fatalf("--infer and --raw are mutually exclusive")
	}
	if infer && protoType != "" {
		fatalf("--infer and --proto-type are mutually exclusive")
	}
	profile, _ := loadProfile(configPath, profileName, vars.m, true)
	profile.ProtoPaths = append(profile.ProtoPaths, protoPaths...)

	if infer && len(profile.ProtoPaths) == 0 {
		fatalf("--infer requires a proto_set (in the profile) or --proto-path")
	}

	var registry *solace.ProtoRegistry
	if !raw && len(profile.ProtoPaths) > 0 {
		var err error
		registry, err = solace.NewProtoRegistry(profile.ProtoPaths)
		if err != nil {
			fatalf("proto registry: %v", err)
		}
	}

	runReceive(profile, solace.ReceiveOptions{
		Topics:      expandTopics(profile, topics),
		IdleTimeout: idleTimeout,
		Duration:    duration,
		Registry:    registry,
		ProtoType:   protoType,
		TopicTypes:  profile.TopicTypes,
		Mode:        "print",
		Count:       count,
		Raw:         raw,
		Envelope:    envelope,
		InferType:   infer,
	})
}

func runStats(args []string) {
	var (
		configPath, profileName string
		idleTimeout, duration   time.Duration
		count, collapse         int
		verbose                 bool
		vars                    = &varsFlag{}
		topics                  stringListFlag
	)
	fs := flag.NewFlagSet("stats", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "", "path to config file (default: ~/.solaz.conf)")
	fs.StringVar(&profileName, "profile", "", "profile name to use (defaults to the first profile in the config)")
	fs.DurationVar(&idleTimeout, "idle-timeout", 30*time.Second, "max time to wait for the next message; 0 waits indefinitely (implied by --duration)")
	fs.DurationVar(&duration, "duration", 0, "total time to receive messages before stopping (0 disables)")
	fs.IntVar(&count, "count", 100, "number of messages to aggregate; 0 means no limit (implied by --duration)")
	fs.IntVar(&collapse, "collapse", 0, "aggregate topic levels with more than N distinct values under one parent into * (0 disables)")
	fs.BoolVar(&verbose, "verbose", false, "enable debug logging to stderr")
	fs.BoolVar(&verbose, "v", false, "shorthand for --verbose")
	fs.Var(vars, "var", "template variable KEY=VALUE; may be repeated. Expands ${KEY} placeholders in profile fields")
	fs.Var(&topics, "topic", "topic subscription pattern, or @NAME for a topic set from the config (required, may be repeated)")
	fs.Parse(args)
	trace.SetVerbose(verbose)
	applyRunLimits(fs, duration, &count, &idleTimeout)

	if collapse < 0 {
		fatalf("--collapse must be >= 0")
	}
	if len(topics) == 0 {
		fatalf("--topic is required")
	}
	profile, _ := loadProfile(configPath, profileName, vars.m, true)

	runReceive(profile, solace.ReceiveOptions{
		Topics:      expandTopics(profile, topics),
		IdleTimeout: idleTimeout,
		Duration:    duration,
		Mode:        "stats",
		Count:       count,
		Collapse:    collapse,
	})
}

// runTypes loads the proto registry from the selected profile and prints
// every known protobuf message type. It does not connect to a broker.
func runTypes(args []string) {
	var (
		configPath, profileName string
		verbose                 bool
		vars                    = &varsFlag{}
		protoPaths              stringListFlag
	)
	fs := flag.NewFlagSet("types", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "", "path to config file (default: ~/.solaz.conf)")
	fs.StringVar(&profileName, "profile", "", "profile name to use (defaults to the first profile in the config)")
	fs.BoolVar(&verbose, "verbose", false, "enable debug logging to stderr")
	fs.BoolVar(&verbose, "v", false, "shorthand for --verbose")
	fs.Var(vars, "var", "template variable KEY=VALUE; may be repeated. Expands ${KEY} placeholders in profile fields")
	fs.Var(&protoPaths, "proto-path", "additional path to search for .proto files (may be repeated)")
	fs.Parse(args)
	trace.SetVerbose(verbose)

	profile, _ := loadProfile(configPath, profileName, vars.m, false)
	profile.ProtoPaths = append(profile.ProtoPaths, protoPaths...)

	if len(profile.ProtoPaths) == 0 {
		fatalf("profile %q has no proto_set and no --proto-path provided", profile.Name)
	}
	registry, err := solace.NewProtoRegistry(profile.ProtoPaths)
	if err != nil {
		fatalf("proto registry: %v", err)
	}
	for _, name := range registry.MessageNames() {
		fmt.Println(name)
	}
}

// runProfiles prints the name of every profile in the config file, one
// per line, in file order (so the first line is the default profile).
// Templates are not expanded: listing must not depend on --var values.
func runProfiles(args []string) {
	var (
		configPath string
		verbose    bool
	)
	fs := flag.NewFlagSet("profiles", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "", "path to config file (default: ~/.solaz.conf)")
	fs.BoolVar(&verbose, "verbose", false, "enable debug logging to stderr")
	fs.BoolVar(&verbose, "v", false, "shorthand for --verbose")
	fs.Parse(args)
	trace.SetVerbose(verbose)

	if configPath == "" {
		configPath = solace.DefaultConfigPath()
	}
	cfg, err := solace.LoadConfig(configPath)
	if err != nil {
		fatalf("config: %v", err)
	}
	trace.Debugf("loaded %d profiles from %s", len(cfg.Profiles), configPath)
	for _, p := range cfg.Profiles {
		fmt.Println(p.Name)
	}
}

// runLearnTypes subscribes to the supplied topics and tries to determine
// the protobuf message type carried on each. Topics already covered by
// the proto set's topic_types (from .conf or the companion .types file) are
// skipped, as are individual messages that carry an
// application_message_type header or a JSON content type. Resolved
// mappings are emitted to stdout as `topic=type` lines; ambiguous or
// conflicting topics surface as `warning:` lines on stderr. With --save,
// the resolved mappings are merged into the companion `.types` file.
func runLearnTypes(args []string) {
	var (
		configPath, profileName string
		idleTimeout, duration   time.Duration
		count                   int
		verbose, save           bool
		vars                    = &varsFlag{}
		topics, protoPaths      stringListFlag
	)
	fs := flag.NewFlagSet("learn-types", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "", "path to config file (default: ~/.solaz.conf)")
	fs.StringVar(&profileName, "profile", "", "profile name to use (defaults to the first profile in the config)")
	fs.DurationVar(&idleTimeout, "idle-timeout", 30*time.Second, "max time to wait for the next message; 0 waits indefinitely (implied by --duration)")
	fs.DurationVar(&duration, "duration", 0, "total time to receive messages before stopping (0 disables)")
	fs.IntVar(&count, "count", 1000, "number of messages to inspect; 0 means no limit (implied by --duration)")
	fs.BoolVar(&save, "save", false, "merge results into <config>.types instead of only printing them")
	fs.BoolVar(&verbose, "verbose", false, "enable debug logging to stderr")
	fs.BoolVar(&verbose, "v", false, "shorthand for --verbose")
	fs.Var(vars, "var", "template variable KEY=VALUE; may be repeated. Expands ${KEY} placeholders in profile fields")
	fs.Var(&topics, "topic", "topic subscription pattern, or @NAME for a topic set from the config (required, may be repeated)")
	fs.Var(&protoPaths, "proto-path", "additional path to search for .proto files (may be repeated)")
	fs.Parse(args)
	trace.SetVerbose(verbose)
	applyRunLimits(fs, duration, &count, &idleTimeout)

	if len(topics) == 0 {
		fatalf("--topic is required")
	}
	profile, resolvedConfigPath := loadProfile(configPath, profileName, vars.m, true)
	profile.ProtoPaths = append(profile.ProtoPaths, protoPaths...)

	if len(profile.ProtoPaths) == 0 {
		fatalf("learn-types requires a proto_set (in the profile) or --proto-path")
	}

	registry, err := solace.NewProtoRegistry(profile.ProtoPaths)
	if err != nil {
		fatalf("proto registry: %v", err)
	}

	opts := solace.ReceiveOptions{
		Topics:      expandTopics(profile, topics),
		IdleTimeout: idleTimeout,
		Duration:    duration,
		Registry:    registry,
		TopicTypes:  profile.TopicTypes,
		Mode:        "learn-types",
		Count:       count,
	}
	if save {
		opts.SaveTypesPath = solace.TypesPath(resolvedConfigPath)
	}
	runReceive(profile, opts)
}
