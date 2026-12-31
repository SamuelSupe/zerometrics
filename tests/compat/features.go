// Print the feature matrix of the pinned reference engine using Prometheus
// defaults. Run this file using promql/go.mod, independently of our binary.
package main

import (
	"encoding/json"
	"os"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/util/features"
)

func main() {
	r := features.NewRegistry()
	promql.NewEngine(promql.EngineOpts{
		EnableAtModifier: true, EnableNegativeOffset: true,
		Parser: parser.NewParser(parser.Options{}), FeatureRegistry: r,
	})
	type signature struct {
		Args     []parser.ValueType `json:"args"`
		Variadic int                `json:"variadic"`
	}
	sig := make(map[string]signature)
	for name, f := range parser.Functions {
		sig[name] = signature{f.ArgTypes, f.Variadic}
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"features": r.Get(), "signatures": sig}); err != nil {
		panic(err)
	}
}
