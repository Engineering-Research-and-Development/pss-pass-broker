package project

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
	"sigs.k8s.io/yaml"
)

const APIVersion = "pss/v1"

type Project struct {
	APIVersion string      `json:"apiVersion" jsonschema:"enum=pss/v1"`
	Pulsar     Pulsar      `json:"pulsar,omitzero"`
	Sources    []Source    `json:"sources,omitempty"`
	AASServers []AASServer `json:"aasServers,omitempty" jsonschema_description:"The first server is the default one."`
	Mappings   []Mapping   `json:"mappings,omitempty"`
	Functions  []Function  `json:"functions,omitempty"`
}

type Pulsar struct {
	Tenant    string    `json:"tenant,omitempty" jsonschema:"default=public"`
	Namespace string    `json:"namespace,omitempty" jsonschema:"default=default"`
	Retention Retention `json:"retention,omitzero" jsonschema_description:"Retention of the namespace's topics (raw data, for replay)."`
}

type Retention struct {
	Days   int `json:"days,omitempty" jsonschema:"minimum=1,default=7"`
	SizeGB int `json:"sizeGB,omitempty" jsonschema:"minimum=1,default=10"`
}

// Source uses the broker's own config keys, so apply can hand it to the broker as is.
type Source struct {
	Name string `json:"name" jsonschema:"pattern=^[A-Za-z0-9][A-Za-z0-9_-]*$"`
	Type string `json:"type" jsonschema:"enum=mqtt,enum=opcua,enum=http"`

	BrokerHost     string `json:"broker_host,omitempty" jsonschema_description:"mqtt"`
	BrokerPort     int    `json:"broker_port,omitempty" jsonschema:"minimum=1,maximum=65535,default=1883" jsonschema_description:"mqtt"`
	TopicSubscribe string `json:"topic_subscribe,omitempty" jsonschema_description:"mqtt: topic filter, e.g. plant/#"`
	ClientID       string `json:"client_id,omitempty" jsonschema_description:"mqtt"`
	Keepalive      int    `json:"keepalive,omitempty" jsonschema:"minimum=1,default=60" jsonschema_description:"mqtt: seconds"`
	QoS            int    `json:"qos,omitempty" jsonschema:"enum=0,enum=1,enum=2" jsonschema_description:"mqtt: subscription QoS"`

	ServerURL            string   `json:"server_url,omitempty" jsonschema_description:"opcua: e.g. opc.tcp://host:4840"`
	NodesToSubscribe     []string `json:"nodes_to_subscribe,omitempty" jsonschema:"minItems=1" jsonschema_description:"opcua: node ids, e.g. ns=3;i=1001"`
	PublishingIntervalMs int      `json:"publishing_interval_ms,omitempty" jsonschema:"minimum=1,default=500" jsonschema_description:"opcua"`
	QueueSize            int      `json:"queue_size,omitempty" jsonschema:"minimum=0" jsonschema_description:"opcua: 0 = server default (usually only the latest value per interval)"`

	Host string `json:"host,omitempty" jsonschema:"default=0.0.0.0" jsonschema_description:"http: bind address"`
	Port int    `json:"port,omitempty" jsonschema:"minimum=1,maximum=65535,default=8000" jsonschema_description:"http"`
}

type AASServer struct {
	Name string `json:"name" jsonschema:"pattern=^[A-Za-z0-9][A-Za-z0-9_-]*$"`
	URL  string `json:"url" jsonschema:"format=uri" jsonschema_description:"Base URL of an IDTA AAS API Part 2 server, e.g. http://aas-env:8081"`
	Auth *Auth  `json:"auth,omitempty"`
}

type Auth struct {
	Type      string               `json:"type" jsonschema:"enum=none,enum=basic,enum=bearer,enum=headers"`
	Username  string               `json:"username,omitempty" jsonschema_description:"basic"`
	SecretRef SecretRef            `json:"secretRef,omitempty" jsonschema_description:"basic: the password; bearer: the token"`
	Headers   map[string]SecretRef `json:"headers,omitempty" jsonschema_description:"headers: header name -> secret"`
}

// SecretRef points to a secret that is never stored in the document: env:NAME or file:/path.
type SecretRef string

type Mapping struct {
	Name       string `json:"name" jsonschema:"pattern=^[A-Za-z0-9][A-Za-z0-9_-]*$"`
	Source     string `json:"source" jsonschema_description:"Name of the source the messages come from."`
	Topic      string `json:"topic" jsonschema:"minLength=1" jsonschema_description:"Source topic filter with MQTT wildcards; +name captures a level, e.g. plant/+id/data."`
	Expr       string `json:"expr" jsonschema:"minLength=1" jsonschema_description:"JSONata expression from the JSON payload to one op or an array of ops."`
	Server     string `json:"server,omitempty" jsonschema_description:"AAS server name; default: the first one."`
	SubmodelID string `json:"submodelId" jsonschema:"minLength=1" jsonschema_description:"Target submodel id; {name} is replaced by the topic capture."`
}

type Function struct {
	Name     string         `json:"name" jsonschema:"pattern=^[A-Za-z0-9][A-Za-z0-9_-]*$"`
	Runtime  string         `json:"runtime" jsonschema:"enum=go,enum=python,enum=java"`
	Artifact string         `json:"artifact" jsonschema:"minLength=1"`
	Inputs   []string       `json:"inputs" jsonschema:"minItems=1" jsonschema_description:"Pulsar topics."`
	Output   string         `json:"output,omitempty" jsonschema_description:"Pulsar topic, e.g. aas-updates."`
	Config   map[string]any `json:"config,omitempty" jsonschema_description:"Passed to the function as user config."`
}

// Problem is one invalid value; Path is a JSON pointer into the document, e.g. /mappings/0/topic.
type Problem struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

type Problems []Problem

func (ps Problems) Error() string {
	lines := make([]string, len(ps))
	for i, p := range ps {
		lines[i] = cmp.Or(p.Path, "/") + ": " + p.Message
	}
	return "invalid project document:\n  " + strings.Join(lines, "\n  ")
}

// Load parses a YAML or JSON project document, validates it and fills in the defaults.
// Validation errors are returned as Problems.
func Load(data []byte) (*Project, error) {
	js, err := yaml.YAMLToJSON(data)
	if err != nil {
		return nil, err
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(js))
	if err != nil {
		return nil, err
	}
	if err := compiledSchema.Validate(doc); err != nil {
		var ve *jsonschema.ValidationError
		if errors.As(err, &ve) {
			return nil, schemaProblems(ve)
		}
		return nil, err
	}
	var p Project
	if err := json.Unmarshal(js, &p); err != nil {
		return nil, err
	}
	if ps := p.check(); len(ps) > 0 {
		return nil, ps
	}
	p.Pulsar.Tenant = cmp.Or(p.Pulsar.Tenant, "public")
	p.Pulsar.Namespace = cmp.Or(p.Pulsar.Namespace, "default")
	p.Pulsar.Retention.Days = cmp.Or(p.Pulsar.Retention.Days, 7)
	p.Pulsar.Retention.SizeGB = cmp.Or(p.Pulsar.Retention.SizeGB, 10)
	return &p, nil
}

func schemaProblems(ve *jsonschema.ValidationError) Problems {
	printer := message.NewPrinter(language.English)
	var ps Problems
	var walk func(*jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			path := ""
			if len(e.InstanceLocation) > 0 {
				path = "/" + strings.Join(e.InstanceLocation, "/")
			}
			msg := e.ErrorKind.LocalizedString(printer)
			if _, ok := e.ErrorKind.(*kind.Pattern); ok && strings.Contains(path, "/auth/") {
				msg = "must be env:NAME or file:/path; secrets are not written in the document" // never echo a secret
			}
			ps = append(ps, Problem{path, msg})
		}
		for _, c := range e.Causes {
			walk(c)
		}
	}
	walk(ve)
	return ps
}

// check covers what the schema cannot: unique names, references and topic/template consistency.
func (p *Project) check() Problems {
	var ps Problems
	add := func(path, format string, args ...any) { ps = append(ps, Problem{path, fmt.Sprintf(format, args...)}) }

	unique := func(list string, names []string) map[string]bool {
		seen := map[string]bool{}
		for i, n := range names {
			if seen[n] {
				add(fmt.Sprintf("/%s/%d/name", list, i), "duplicate name %q", n)
			}
			seen[n] = true
		}
		return seen
	}
	sources := unique("sources", names(p.Sources, func(s Source) string { return s.Name }))
	servers := unique("aasServers", names(p.AASServers, func(s AASServer) string { return s.Name }))
	unique("mappings", names(p.Mappings, func(m Mapping) string { return m.Name }))
	unique("functions", names(p.Functions, func(f Function) string { return f.Name }))

	for i, m := range p.Mappings {
		at := fmt.Sprintf("/mappings/%d/", i)
		if !sources[m.Source] {
			add(at+"source", "unknown source %q", m.Source)
		}
		switch {
		case m.Server != "" && !servers[m.Server]:
			add(at+"server", "unknown AAS server %q", m.Server)
		case len(p.AASServers) == 0:
			add(at+"server", "no aasServers configured")
		}
		captures, err := TopicCaptures(m.Topic)
		if err != nil {
			add(at+"topic", "%v", err)
			continue
		}
		for _, match := range placeholder.FindAllStringSubmatch(m.SubmodelID, -1) {
			if !captures[match[1]] {
				add(at+"submodelId", "{%s} is not captured by the topic (use +%s in it)", match[1], match[1])
			}
		}
	}
	return ps
}

func names[T any](items []T, name func(T) string) []string {
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = name(item)
	}
	return out
}

var (
	placeholder = regexp.MustCompile(`\{([^{}]*)\}`)
	captureName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// TopicCaptures validates an MQTT topic filter whose single-level wildcards may be named
// ("plant/+id/data") and returns the capture names.
func TopicCaptures(filter string) (map[string]bool, error) {
	captures := map[string]bool{}
	levels := strings.Split(filter, "/")
	for i, level := range levels {
		switch {
		case level == "#":
			if i != len(levels)-1 {
				return nil, errors.New("'#' must be the last level")
			}
		case strings.HasPrefix(level, "+") && level != "+":
			name := level[1:]
			if !captureName.MatchString(name) {
				return nil, fmt.Errorf("invalid capture name %q: use letters, digits and _", name)
			}
			if captures[name] {
				return nil, fmt.Errorf("capture %q is used twice", name)
			}
			captures[name] = true
		case level != "+" && strings.ContainsAny(level, "+#"):
			return nil, fmt.Errorf("level %q: wildcards must fill a whole level", level)
		}
	}
	return captures, nil
}
