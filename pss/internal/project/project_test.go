package project

import (
	"errors"
	"strings"
	"testing"
)

const valid = `
apiVersion: pss/v1
sources:
  - { name: plant-mqtt, type: mqtt, broker_host: mosquitto, topic_subscribe: "plant/#" }
  - { name: line-opcua, type: opcua, server_url: "opc.tcp://plc:4840", nodes_to_subscribe: ["ns=3;i=1001"] }
  - { name: http, type: http, port: 8000 }
aasServers:
  - { name: default, url: "http://aas-env:8081" }
  - name: partner
    url: "https://aas.example.com/api/v3.0"
    auth: { type: basic, username: svc, secretRef: "env:AAS_PASSWORD" }
mappings:
  - name: washer-temp
    source: plant-mqtt
    topic: "plant/+line/+id/data"
    expr: '{ "op": "set", "path": "Status.Temp", "value": temp * 0.1 }'
    submodelId: "urn:example:{line}:{id}"
  - { name: opc, source: line-opcua, topic: "ns=3;i=1001", expr: '$', server: partner, submodelId: "urn:x" }
functions:
  - { name: custom, runtime: python, artifact: custom.py, inputs: [plant-raw], output: aas-updates, config: { k: 1 } }
`

func TestLoadValid(t *testing.T) {
	p, err := Load([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if p.Pulsar != (Pulsar{"public", "default", Retention{7, 10}}) {
		t.Errorf("defaults not applied: %+v", p.Pulsar)
	}
	if p.Mappings[0].SubmodelID != "urn:example:{line}:{id}" || p.AASServers[1].Auth.SecretRef != "env:AAS_PASSWORD" {
		t.Errorf("decoded wrongly: %+v", p)
	}
}

func TestLoadJSON(t *testing.T) {
	if _, err := Load([]byte(`{"apiVersion": "pss/v1"}`)); err != nil {
		t.Fatal(err)
	}
}

func TestLoadInvalid(t *testing.T) {
	cases := []struct {
		name, doc, path, msg string
	}{
		{"not a mapping", `[1]`, "", "want object"},
		{"wrong apiVersion", `apiVersion: pss/v2`, "/apiVersion", "pss/v1"},
		{"unknown key", "apiVersion: pss/v1\nsourcse: []", "", "sourcse"},
		{"bad retention", "apiVersion: pss/v1\npulsar: { retention: { days: 0 } }", "/pulsar/retention/days", "minimum"},
		{"mqtt without host", "apiVersion: pss/v1\nsources: [{ name: m, type: mqtt, topic_subscribe: a }]", "/sources/0", "broker_host"},
		{"opcua without nodes", "apiVersion: pss/v1\nsources: [{ name: o, type: opcua, server_url: x }]", "/sources/0", "nodes_to_subscribe"},
		{"unknown source type", "apiVersion: pss/v1\nsources: [{ name: k, type: kafka }]", "/sources/0/type", "mqtt"},
		{"bad name", "apiVersion: pss/v1\nsources: [{ name: 'a b', type: http }]", "/sources/0/name", "does not match"},
		{"duplicate name", "apiVersion: pss/v1\nsources: [{ name: h, type: http }, { name: h, type: http }]", "/sources/1/name", "duplicate"},
		{"bad url", "apiVersion: pss/v1\naasServers: [{ name: a, url: 'not a url' }]", "/aasServers/0/url", "uri"},
		{"bearer without secret", "apiVersion: pss/v1\naasServers: [{ name: a, url: 'http://a', auth: { type: bearer } }]", "/aasServers/0/auth", "secretRef"},
		{"inline secret", "apiVersion: pss/v1\naasServers: [{ name: a, url: 'http://a', auth: { type: bearer, secretRef: hunter2 } }]", "/aasServers/0/auth/secretRef", "env:NAME"},
		{"inline header secret", "apiVersion: pss/v1\naasServers: [{ name: a, url: 'http://a', auth: { type: headers, headers: { X-Key: hunter2 } } }]", "/aasServers/0/auth/headers/X-Key", "env:NAME"},
		{"function without inputs", "apiVersion: pss/v1\nfunctions: [{ name: f, runtime: go, artifact: f, inputs: [] }]", "/functions/0/inputs", "minItems"},
	}
	mapping := "apiVersion: pss/v1\nsources: [{ name: s, type: http }]\naasServers: [{ name: a, url: 'http://a' }]\nmappings: [%s]"
	for _, c := range []struct{ name, mapping, path, msg string }{
		{"unknown source", "{ name: m, source: x, topic: t, expr: '$', submodelId: s }", "/mappings/0/source", `unknown source "x"`},
		{"unknown server", "{ name: m, source: s, topic: t, expr: '$', server: x, submodelId: s }", "/mappings/0/server", `unknown AAS server "x"`},
		{"missing expr", "{ name: m, source: s, topic: t, submodelId: s }", "/mappings/0", "expr"},
		{"hash not last", "{ name: m, source: s, topic: 'a/#/b', expr: '$', submodelId: s }", "/mappings/0/topic", "last level"},
		{"partial wildcard", "{ name: m, source: s, topic: 'a/b+', expr: '$', submodelId: s }", "/mappings/0/topic", "whole level"},
		{"bad capture", "{ name: m, source: s, topic: 'a/+1x', expr: '$', submodelId: s }", "/mappings/0/topic", "capture name"},
		{"capture twice", "{ name: m, source: s, topic: 'a/+id/+id', expr: '$', submodelId: s }", "/mappings/0/topic", "twice"},
		{"uncaptured placeholder", "{ name: m, source: s, topic: 'a/+id', expr: '$', submodelId: 'urn:{line}:{id}' }", "/mappings/0/submodelId", "{line}"},
	} {
		cases = append(cases, struct{ name, doc, path, msg string }{c.name, strings.Replace(mapping, "%s", c.mapping, 1), c.path, c.msg})
	}
	cases = append(cases, struct{ name, doc, path, msg string }{"mapping without servers",
		"apiVersion: pss/v1\nsources: [{ name: s, type: http }]\nmappings: [{ name: m, source: s, topic: t, expr: '$', submodelId: s }]",
		"/mappings/0/server", "no aasServers"})

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load([]byte(c.doc))
			var ps Problems
			if !errors.As(err, &ps) {
				t.Fatalf("want Problems, got %v", err)
			}
			if strings.Contains(err.Error(), "hunter2") {
				t.Errorf("secret echoed in the error: %v", err)
			}
			for _, p := range ps {
				if p.Path == c.path && strings.Contains(p.Message, c.msg) {
					return
				}
			}
			t.Errorf("want a problem at %q containing %q, got:\n%v", c.path, c.msg, err)
		})
	}
}

func TestLoadUnparsable(t *testing.T) {
	if _, err := Load([]byte("a: [")); err == nil {
		t.Fatal("want an error")
	}
}
