package project

import (
	"bytes"
	"encoding/json"

	invopop "github.com/invopop/jsonschema"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Schema is the JSON Schema of the project document from Go types
func Schema() []byte {
	s := (&invopop.Reflector{}).Reflect(&Project{})
	s.ID = ""
	s.Title = "pss project document " + APIVersion
	out, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		panic(err)
	}
	return append(out, '\n')
}

var compiledSchema = func() *jsonschema.Schema {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(Schema()))
	if err != nil {
		panic(err)
	}
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	if err := c.AddResource("project.json", doc); err != nil {
		panic(err)
	}
	return c.MustCompile("project.json")
}()

func (SecretRef) JSONSchema() *invopop.Schema {
	return &invopop.Schema{
		Type:        "string",
		Pattern:     `^(env:[A-Za-z_][A-Za-z0-9_]*|file:.+)$`,
		Description: "env:NAME (environment variable) or file:/path (file content)",
	}
}

func (Source) JSONSchemaExtend(s *invopop.Schema) {
	s.AllOf = []*invopop.Schema{
		requiredWhen("mqtt", "broker_host", "topic_subscribe"),
		requiredWhen("opcua", "server_url", "nodes_to_subscribe"),
	}
}

func (Auth) JSONSchemaExtend(s *invopop.Schema) {
	s.AllOf = []*invopop.Schema{
		requiredWhen("basic", "username", "secretRef"),
		requiredWhen("bearer", "secretRef"),
		requiredWhen("headers", "headers"),
	}
}

// requiredWhen requires the given keys when the object's type is typ.
func requiredWhen(typ string, keys ...string) *invopop.Schema {
	props := invopop.NewProperties()
	props.Set("type", &invopop.Schema{Const: typ})
	return &invopop.Schema{If: &invopop.Schema{Properties: props}, Then: &invopop.Schema{Required: keys}}
}
