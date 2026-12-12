package agents

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var (
	ErrInvalidOutputSchema     = errors.New("invalid output schema")
	ErrUnsupportedOutputSchema = typed(ErrUnsupportedFeature, "native provider does not support output schemas")
	ErrInvalidStructuredOutput = errors.New("invalid structured output")
	ErrNoStructuredOutput      = errors.New("structured output is unavailable")
	ErrDecodeStructuredOutput  = errors.New("cannot decode structured output")
)

func outputSchemaConfigurationError(p Provider) error {
	return &Error{Kind: ErrUnsupportedFeature, Provider: safeProvider(p), Operation: "configure", message: "invalid output schema; provide a locally valid self-contained OutputSchema", cause: ErrInvalidOutputSchema}
}

type outputValidator struct {
	schema   *jsonschema.Schema
	document map[string]any
}

type outputSchemaLoader struct{}

func (outputSchemaLoader) Load(string) (any, error) {
	return nil, errors.New("output schemas cannot retrieve external resources")
}

func compileOutputSchema(schema map[string]any) (output *outputValidator, err error) {
	// The schema library also validates schemas against its meta-schemas.
	// Unsupported numeric values can panic there; callers must receive the
	// same redacted configuration error as for other invalid schema inputs.
	defer func() {
		if recover() != nil {
			output, err = nil, ErrInvalidOutputSchema
		}
	}()
	if schema == nil {
		return nil, nil
	}
	data, err := json.Marshal(schema)
	if err != nil {
		return nil, ErrInvalidOutputSchema
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		return nil, ErrInvalidOutputSchema
	}
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(outputSchemaLoader{})
	if err := compiler.AddResource("urn:output", value); err != nil {
		return nil, ErrInvalidOutputSchema
	}
	compiled, err := compiler.Compile("urn:output")
	if err != nil {
		return nil, ErrInvalidOutputSchema
	}
	// Retain the normalized document as well as its compiled validator. Caller
	// serializers must not run again when configuring or copying the agent.
	return &outputValidator{schema: compiled, document: value.(map[string]any)}, nil
}

// copyOutputSchema preserves integer precision in schema bounds as well as
// isolating nested maps. Configuration paths normalize caller input first.
func copyOutputSchema(schema map[string]any) map[string]any {
	if schema == nil {
		return nil
	}
	data, err := json.Marshal(schema)
	if err != nil {
		panic("non-JSON output schema")
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		panic("non-JSON output schema")
	}
	return value.(map[string]any)
}

func (v *outputValidator) validate(data json.RawMessage) (output json.RawMessage, err error) {
	// Treat library panics caused by unsupported input as validation failures.
	// Do not include the panic value: it can contain schema or model data.
	defer func() {
		if recover() != nil {
			output, err = nil, ErrInvalidStructuredOutput
		}
	}()
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: backend returned no JSON value", ErrInvalidStructuredOutput)
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("%w: expected one JSON value", ErrInvalidStructuredOutput)
	}
	if err := v.schema.Validate(value); err != nil {
		// Schema errors can include model output values; never expose them.
		return nil, fmt.Errorf("%w: JSON does not match output schema", ErrInvalidStructuredOutput)
	}
	// Publish the exact document that was validated. Keeping the original bytes
	// could retain duplicate object members: map decoding uses the last value,
	// while decoding those bytes into a Go struct can merge earlier values.
	// UnmarshalJSON preserves numbers as json.Number, so this loses no precision.
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot encode validated JSON", ErrInvalidStructuredOutput)
	}
	return canonical, nil
}

// DecodeStructured decodes a result's validated JSON into a Go value. Check the
// task error before decoding. Errors never include the model's output values.
func DecodeStructured[T any](result Result) (T, error) {
	var value T
	if len(result.Structured) == 0 {
		return value, ErrNoStructuredOutput
	}
	if err := json.Unmarshal(result.Structured, &value); err != nil {
		// Even custom UnmarshalJSON errors may contain sensitive output.
		var zero T
		return zero, fmt.Errorf("%w: JSON is invalid or incompatible with the Go type", ErrDecodeStructuredOutput)
	}
	return value, nil
}
