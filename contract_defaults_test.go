package camunda

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The golden defaults trace (spec/defaults.json, vendored in
// internal/contract/testdata) replayed against the root package's own
// configuration: what a client built with no options, under one environment
// variable, actually resolves. internal/contract replays the same trace
// against contract.ResolveDefault.
//
// Every place the root deliberately does not follow the contract is listed in
// rootDefaultsDivergences with its reason. The test fails if a listed case
// starts matching the contract (remove its entry) or an unlisted case diverges.

// rootDefaultsDivergences maps a trace case name to why the root differs.
var rootDefaultsDivergences = map[string]string{
	// Strict toggles: the root rejects a value that is not a recognised on/off
	// spelling instead of reading it as false (no silent failure, AGENTS.md).
	"env/call.retryUnknownOutcome=maybe":     "strict toggle: an unrecognised value is a configuration error",
	"env/initiation.retryBackpressure=maybe": "strict toggle: an unrecognised value is a configuration error",

	// The root's REST call retry predates the contract kernel and is a public,
	// documented default (CAMUNDA_SDK_HTTP_RETRY_*); changing it would change
	// every caller's retry budget.
	"default/call.maxAttempts": "root retries 4 attempts (CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS)",
	"default/call.retryMaxMs":  "root caps the retry delay at 5s (CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS)",

	// worker.maxJobsActive: the REST worker's capacity is MaxConcurrentJobs
	// (default 10, CAMUNDA_WORKER_MAX_CONCURRENT_JOBS), which also bounds each
	// activation's maxJobsToActivate.
	"default/worker.maxJobsActive": "root worker capacity defaults to 10 concurrent jobs",
}

// rootDefaultsUnresolved lists contract keys the root configuration has no
// setting for, with the reason. Their cases are skipped.
var rootDefaultsUnresolved = map[string]string{
	"auth.backoffBaseMs":         "internal/auth keeps its own token-endpoint backoff; no root setting",
	"auth.backoffCapMs":          "internal/auth keeps its own token-endpoint backoff; no root setting",
	"gate.floorBackoffBaseMs":    "internal/backpressure owns the HTTP gate (floor backoff 25ms); no root setting",
	"gate.floorBackoffCapMs":     "internal/backpressure owns the HTTP gate; no root setting",
	"initiation.maxInFlight":     "the root has no initiation in-flight limiter",
	"initiation.overflow":        "the root has no initiation in-flight limiter",
	"initiation.maxWaitMs":       "the root has no initiation in-flight limiter",
	"falcon.reconnectBaseMs":     "falcon.go keeps its own reconnect policy; the falconLink kernel is not wired",
	"falcon.reconnectCapMs":      "falcon.go keeps its own reconnect policy; the falconLink kernel is not wired",
	"falcon.maxFailures":         "falcon.go keeps its own reconnect policy; the falconLink kernel is not wired",
	"falcon.reprobeMs":           "falcon.go keeps its own reconnect policy; the falconLink kernel is not wired",
	"falcon.minUpMs":             "falcon.go keeps its own reconnect policy; the falconLink kernel is not wired",
	"worker.commandAckTimeoutMs": "fixed 30s job-command ack timeout in worker.go, not configuration",
}

// resolveRootDefault resolves a contract key from the root configuration.
func resolveRootDefault(key string, getenv func(string) string) (any, error) {
	cfg, err := loadConfig(getenv, nil, WithNoAuth())
	if err != nil {
		return nil, err
	}
	ms := func(d time.Duration) int { return int(d / time.Millisecond) }
	switch key {
	case "worker.pollIntervalMs":
		cfg.RestAddress = "http://localhost:1"
		cfg.LogLevel = LogOff
		c, err := newFromConfig(cfg)
		if err != nil {
			return nil, err
		}
		w := c.NewJobWorker("defaults", func(context.Context, *Job) (map[string]any, error) { return nil, nil })
		return ms(w.pollInterval), nil
	case "worker.pollBackpressureBaseMs":
		return ms(backpressureRetryBase), nil
	case "worker.pollErrorBaseMs":
		return ms(activationRetryBase), nil
	case "worker.pollErrorCapMs":
		return ms(activationRetryMax), nil
	case "worker.maxJobsActive":
		return cfg.WorkerDefaults.MaxConcurrentJobs, nil
	case "jobCommandRetry.unfencedFailAndError":
		switch cfg.JobCommandRetry.UnfencedFailAndError {
		case UnfencedRetryOff:
			return "Off", nil
		case UnfencedRetryWithinLease:
			return "Within_Lease", nil
		}
		return nil, fmt.Errorf("unmapped mode %v", cfg.JobCommandRetry.UnfencedFailAndError)
	case "jobCommandRetry.leaseMarginMs":
		return ms(cfg.JobCommandRetry.LeaseMargin), nil
	case "call.maxAttempts":
		return cfg.Retry.MaxAttempts, nil
	case "call.retryBaseMs":
		return ms(cfg.Retry.BaseDelay), nil
	case "call.retryMaxMs":
		return ms(cfg.Retry.MaxDelay), nil
	case "call.retryUnknownOutcome":
		return cfg.RetryUnknownOutcome, nil
	case "initiation.retryBackpressure":
		return cfg.RetryInitiationBackpressure, nil
	}
	return nil, fmt.Errorf("no root mapping for %q", key)
}

func TestContractDefaultsReplayAgainstRootConfig(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("internal", "contract", "testdata", "traces", "defaults.json"))
	if err != nil {
		t.Fatal(err)
	}
	var trace struct {
		Cases []struct {
			Name   string            `json:"name"`
			Key    string            `json:"key"`
			Env    map[string]string `json:"env"`
			Expect map[string]any    `json:"expect"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &trace); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, c := range trace.Cases {
		seen[c.Name] = true
		t.Run(c.Name, func(t *testing.T) {
			if why, ok := rootDefaultsUnresolved[c.Key]; ok {
				t.Skip(why)
			}
			getenv := func(name string) string {
				if c.Env != nil && name == c.Env["name"] {
					return c.Env["value"]
				}
				return ""
			}
			got, err := resolveRootDefault(c.Key, getenv)
			wantErr, _ := c.Expect["error"].(bool)
			var matches bool
			switch {
			case wantErr:
				matches = err != nil
			case err != nil:
				matches = false
			default:
				gj, _ := json.Marshal(got)
				wj, _ := json.Marshal(c.Expect["value"])
				matches = string(gj) == string(wj)
			}
			why, divergent := rootDefaultsDivergences[c.Name]
			switch {
			case !matches && !divergent:
				t.Fatalf("%s: root resolved %v (err %v), contract expects %v", c.Key, got, err, c.Expect)
			case matches && divergent:
				t.Fatalf("%s now matches the contract; remove its divergence (%s)", c.Name, why)
			}
		})
	}
	for name := range rootDefaultsDivergences {
		if !seen[name] {
			t.Errorf("divergence %q names no trace case", name)
		}
	}
}
