// Package contracttest validates actual wire JSON against the OpenAPI 3.1
// contract. It is imported by tests only, never by the service runtime.
package contracttest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/speakeasy-api/openapi/openapi"
	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"go.yaml.in/yaml/v3"
)

const documentURL = "https://schemas.example/ton-webhooks/openapi.json"

type Validator struct {
	Document  map[string]any
	schemas   map[string]*jsonschema.Schema
	responses map[string]map[string]*jsonschema.Schema
	requests  map[string]*jsonschema.Schema
	headers   map[string]*jsonschema.Schema
	mux       *http.ServeMux
}

var cached = sync.OnceValues(load)

func New(t testing.TB) *Validator {
	t.Helper()
	v, err := cached()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func load() (*Validator, error) {
	raw := contract.Specification()
	_, issues, err := openapi.Unmarshal(context.Background(), bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	if len(issues) != 0 {
		return nil, fmt.Errorf("invalid OpenAPI: %v", issues)
	}
	v := &Validator{schemas: map[string]*jsonschema.Schema{}, responses: map[string]map[string]*jsonschema.Schema{}, requests: map[string]*jsonschema.Schema{}, headers: map[string]*jsonschema.Schema{}, mux: http.NewServeMux()}
	if err := yaml.Unmarshal(raw, &v.Document); err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	c.AssertFormat()
	if err := c.AddResource(documentURL, v.Document); err != nil {
		return nil, err
	}
	schemas := v.Document["components"].(map[string]any)["schemas"].(map[string]any)
	for name := range schemas {
		compiled, err := c.Compile(documentURL + "#/components/schemas/" + name)
		if err != nil {
			return nil, err
		}
		v.schemas[name] = compiled
	}
	webhook := v.Document["webhooks"].(map[string]any)["subscriptionDelivery"].(map[string]any)["post"].(map[string]any)
	for i, value := range webhook["parameters"].([]any) {
		parameter := value.(map[string]any)
		compiled, err := c.Compile(fmt.Sprintf("%s#/webhooks/subscriptionDelivery/post/parameters/%d/schema", documentURL, i))
		if err != nil {
			return nil, err
		}
		v.headers[parameter["name"].(string)] = compiled
	}
	for path, item := range v.Document["paths"].(map[string]any) {
		for method, value := range item.(map[string]any) {
			if method == "parameters" {
				continue
			}
			operation := value.(map[string]any)
			pattern := strings.ToUpper(method) + " " + path
			v.mux.HandleFunc(pattern, func(http.ResponseWriter, *http.Request) {})
			v.responses[pattern] = map[string]*jsonschema.Schema{}
			prefix := documentURL + "#/paths/" + strings.ReplaceAll(path, "/", "~1") + "/" + method
			if _, ok := operation["requestBody"]; ok {
				compiled, err := c.Compile(prefix + "/requestBody/content/application~1json/schema")
				if err != nil {
					return nil, err
				}
				v.requests[pattern] = compiled
			}
			for status, response := range operation["responses"].(map[string]any) {
				schema := prefix + "/responses/" + status + "/content/application~1json/schema"
				r := response.(map[string]any)
				if reference, ok := r["$ref"].(string); ok {
					schema = documentURL + reference + "/content/application~1json/schema"
					// All referenced responses use the common JSON error body.
				} else if _, ok := r["content"]; !ok {
					v.responses[pattern][status] = nil
					continue
				}
				compiled, err := c.Compile(schema)
				if err != nil {
					return nil, err
				}
				v.responses[pattern][status] = compiled
			}
		}
	}
	return v, nil
}

func validate(schema *jsonschema.Schema, raw []byte) error {
	if schema == nil {
		if len(raw) != 0 {
			return fmt.Errorf("expected empty body")
		}
		return nil
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	return schema.Validate(value)
}

func (v *Validator) Schema(name string, raw []byte) error {
	schema, ok := v.schemas[name]
	if !ok {
		return fmt.Errorf("unknown schema %s", name)
	}
	return validate(schema, raw)
}

// Webhook validates bytes received by a real HTTP endpoint, including the
// required Standard Webhooks headers. Cryptographic verification stays separate.
func (v *Validator) Webhook(raw []byte, headers http.Header) error {
	for name, schema := range v.headers {
		value := headers.Get(name)
		if value == "" {
			return fmt.Errorf("missing webhook header %s", name)
		}
		encoded, _ := json.Marshal(value)
		if err := validate(schema, encoded); err != nil {
			return fmt.Errorf("header %s: %w", name, err)
		}
	}
	return v.Schema("WebhookBody", raw)
}

func (v *Validator) Request(r *http.Request, raw []byte) error {
	_, pattern := v.mux.Handler(r)
	if pattern == "" {
		return fmt.Errorf("undocumented request %s %s", r.Method, r.URL.Path)
	}
	return validate(v.requests[pattern], raw)
}

func (v *Validator) Response(r *http.Request, status int, raw []byte) error {
	_, pattern := v.mux.Handler(r)
	if pattern == "" {
		return fmt.Errorf("undocumented response %s %s", r.Method, r.URL.Path)
	}
	schemas := v.responses[pattern]
	schema, ok := schemas[strconv.Itoa(status)]
	if !ok {
		schema, ok = schemas["default"]
	}
	if !ok {
		return fmt.Errorf("undocumented status %d for %s", status, pattern)
	}
	return validate(schema, raw)
}
