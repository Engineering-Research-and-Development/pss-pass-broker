package schema

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/Engineering-Research-and-Development/pss-pass-broker/pss/internal/project"
)

var update = flag.Bool("update", false, "rewrite project.v1.json from the Go types")

func TestProjectSchemaUpToDate(t *testing.T) {
	generated := project.Schema()
	if *update {
		if err := os.WriteFile("project.v1.json", generated, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	committed, err := os.ReadFile("project.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bytes.ReplaceAll(committed, []byte("\r\n"), []byte("\n")), generated) {
		t.Fatal("project.v1.json is out of date: run go test ./schema -update")
	}
}

func TestProjectExample(t *testing.T) {
	data, err := os.ReadFile("examples/project.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := project.Load(data); err != nil {
		t.Fatal(err)
	}
}

func TestAASUpdates(t *testing.T) {
	c := jsonschema.NewCompiler()
	sch, err := c.Compile("aas-updates.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	validate := func(doc string) error {
		v, err := jsonschema.UnmarshalJSON(strings.NewReader(doc))
		if err != nil {
			t.Fatal(err)
		}
		return sch.Validate(v)
	}

	examples, _ := filepath.Glob("examples/aas-updates/*.json")
	if len(examples) == 0 {
		t.Fatal("no examples")
	}
	for _, path := range examples {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := validate(string(data)); err != nil {
			t.Errorf("%s: %v", path, err)
		}
	}

	for name, doc := range map[string]string{
		"no ops":             `{"submodelId": "s", "ops": []}`,
		"no submodelId":      `{"ops": [{"op": "set", "path": "A", "value": 1}]}`,
		"old PoC format":     `{"submodelId": "s", "elementsToUpdate": [{"idShortPath": "A", "value": "1"}]}`,
		"unknown op":         `{"submodelId": "s", "ops": [{"op": "delete", "path": "A"}]}`,
		"set without value":  `{"submodelId": "s", "ops": [{"op": "set", "path": "A"}]}`,
		"set with element":   `{"submodelId": "s", "ops": [{"op": "set", "path": "A", "value": 1, "element": {}}]}`,
		"append no element":  `{"submodelId": "s", "ops": [{"op": "append", "path": "A"}]}`,
		"append no type":     `{"submodelId": "s", "ops": [{"op": "append", "path": "A", "element": {"value": 1}}]}`,
		"slash path":         `{"submodelId": "s", "ops": [{"op": "set", "path": "Status/Temp", "value": 1}]}`,
		"empty path segment": `{"submodelId": "s", "ops": [{"op": "set", "path": "Status..Temp", "value": 1}]}`,
		"empty server":       `{"server": "", "submodelId": "s", "ops": [{"op": "set", "path": "A", "value": 1}]}`,
	} {
		if validate(doc) == nil {
			t.Errorf("%s: accepted %s", name, doc)
		}
	}
	if err := validate(`{"submodelId": "s", "ops": [{"op": "set", "path": "List[2].Value", "value": null}]}`); err != nil {
		t.Errorf("list index path: %v", err)
	}
}
