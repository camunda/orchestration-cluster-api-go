package camunda_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// The runtime takes its decisions from the kernel (internal/contract). A machine
// that only its trace replay calls proves the copy of the kernel, not the SDK, so
// every machine wired into the runtime must keep a call site outside the kernel.
func TestKernelMachinesHaveRuntimeCallSites(t *testing.T) {
	machines := map[string][]string{
		"backpressure": {"NewBackpressure"},
		"rpc_gate":     {"AdmitsRPC", "UsesBackpressureGate"},
		"settle":       {"NewCommandSettle"},
		"lease":        {"LeaseHeld"},
		"handler":      {"DecideHandler"},
		"initiation":   {"NewInitiationLimiter", "InitiationStep", "RouteOf", "RouteOutcome"},
		"falcon_link":  {"NewDefaultFalconLink", "MapFrame", "SettleOnLinkLoss", "RestResendSafe"},
		"defaults":     {"ResolveDefault"},
	}
	used := kernelNamesUsedByRuntime(t)
	for machine, names := range machines {
		for _, name := range names {
			if !used[name] {
				t.Errorf("%s: the runtime does not use the kernel's %s", machine, name)
			}
		}
	}
}

// kernelNamesUsedByRuntime collects every name the non-test runtime code selects
// in a file that imports the kernel (contract.X, or a method of a kernel value).
func kernelNamesUsedByRuntime(t *testing.T) map[string]bool {
	t.Helper()
	used := map[string]bool{}
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch filepath.ToSlash(path) {
			case ".git", "node_modules", "client", "pb", "cmd", "tools", "examples", "external-spec", "internal/contract":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		imports := false
		for _, imp := range f.Imports {
			imports = imports || strings.HasSuffix(strings.Trim(imp.Path.Value, `"`), "/internal/contract")
		}
		if !imports {
			return nil
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				used[sel.Sel.Name] = true
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return used
}
