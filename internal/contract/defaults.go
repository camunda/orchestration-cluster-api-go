package contract

import (
	"fmt"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// SDK defaults (spec/defaults.json): the resolved-configuration view of the
// contract. ResolveDefault maps each spec key to its value with no
// configuration and the given environment, using the contract's resolution
// rules. The golden trace defaults.json replays against it.
// ---------------------------------------------------------------------------

// Contract defaults that have no machine of their own.
const (
	DefaultMaxJobsActive          = 32
	DefaultLeaseMarginMs          = 2_000
	DefaultCommandAckTimeoutMs    = 30_000
	DefaultCallMaxAttempts        = 3
	DefaultCallRetryBaseMs        = 100
	DefaultCallRetryMaxMs         = 2_000
	DefaultInitiationMaxInFlight  = 0
	DefaultInitiationMaxWaitMs    = 0
	maxInitiationInFlight         = 10_000  // Slot_Count'Last
	maxInitiationWaitMs           = 600_000 // Initiation_Wait_Ms'Last
	EnvJobCommandRetryUnfenced    = "CAMUNDA_JOB_COMMAND_RETRY_UNFENCED"
	EnvJobCommandRetryLeaseMargin = "CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS"
	EnvRetryUnknownOutcome        = "CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME"
	EnvInitiationRetryBackpress   = "CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE"
	EnvInitiationMaxInFlight      = "CAMUNDA_SDK_INITIATION_MAX_IN_FLIGHT"
	EnvInitiationOverflow         = "CAMUNDA_SDK_INITIATION_OVERFLOW"
	EnvInitiationMaxWaitMs        = "CAMUNDA_SDK_INITIATION_MAX_WAIT_MS"
)

// envToggle is Env_Toggle: blank keeps the default; on/true/yes/1
// (case-insensitive) enable; anything else disables.
func envToggle(raw string, def bool) bool {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return def
	}
	return v == "on" || v == "true" || v == "yes" || v == "1"
}

// parseNat is Parse_Nat: decimal digits only, else the fallback.
func parseNat(s string, fallback, limit int) int {
	if s == "" {
		return fallback
	}
	acc := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			return fallback
		}
		acc = acc*10 + int(c-'0')
		if acc > limit {
			acc = limit
		}
	}
	return acc
}

// ResolveDefault returns the resolved value of a spec/defaults.json key, given
// getenv (nil reads nothing). Values are int, bool or the spec's enum image
// (string). An env value the contract rejects returns an error; an unknown key
// returns an error too.
func ResolveDefault(key string, getenv func(string) string) (any, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	switch key {
	case "worker.pollIntervalMs":
		return DefaultPollIntervalMs, nil
	case "worker.pollBackpressureBaseMs":
		return DefaultBackpressureBaseMs, nil
	case "worker.pollErrorBaseMs":
		return DefaultPollErrorBaseMs, nil
	case "worker.pollErrorCapMs":
		return DefaultPollErrorCapMs, nil
	case "worker.maxJobsActive":
		return DefaultMaxJobsActive, nil
	case "auth.backoffBaseMs":
		return DefaultAuthBaseMs, nil
	case "auth.backoffCapMs":
		return DefaultAuthCapMs, nil
	case "jobCommandRetry.unfencedFailAndError":
		switch u := strings.TrimSpace(getenv(EnvJobCommandRetryUnfenced)); u {
		case "", "off":
			return "Off", nil
		case "within-lease":
			return "Within_Lease", nil
		default:
			return nil, fmt.Errorf("%s: expected off or within-lease, got %q", EnvJobCommandRetryUnfenced, u)
		}
	case "jobCommandRetry.leaseMarginMs":
		m := strings.TrimSpace(getenv(EnvJobCommandRetryLeaseMargin))
		if m == "" {
			return DefaultLeaseMarginMs, nil
		}
		v, err := strconv.Atoi(m)
		if err != nil || v < 0 {
			return nil, fmt.Errorf("%s: expected a non-negative integer, got %q", EnvJobCommandRetryLeaseMargin, m)
		}
		return v, nil
	case "worker.commandAckTimeoutMs":
		return DefaultCommandAckTimeoutMs, nil
	case "call.maxAttempts":
		return DefaultCallMaxAttempts, nil
	case "call.retryBaseMs":
		return DefaultCallRetryBaseMs, nil
	case "call.retryMaxMs":
		return DefaultCallRetryMaxMs, nil
	case "call.retryUnknownOutcome":
		return envToggle(getenv(EnvRetryUnknownOutcome), false), nil
	case "gate.floorBackoffBaseMs":
		return DefaultFloorBackoffBaseMs, nil
	case "gate.floorBackoffCapMs":
		return DefaultFloorBackoffCapMs, nil
	case "initiation.retryBackpressure":
		return envToggle(getenv(EnvInitiationRetryBackpress), false), nil
	case "initiation.maxInFlight":
		return parseNat(getenv(EnvInitiationMaxInFlight), DefaultInitiationMaxInFlight, maxInitiationInFlight), nil
	case "initiation.overflow":
		if strings.ToUpper(getenv(EnvInitiationOverflow)) == "BLOCK" {
			return "Block", nil
		}
		return "Fail_Fast", nil
	case "initiation.maxWaitMs":
		return parseNat(getenv(EnvInitiationMaxWaitMs), DefaultInitiationMaxWaitMs, maxInitiationWaitMs), nil
	case "falcon.reconnectBaseMs":
		return DefaultLinkBaseMs, nil
	case "falcon.reconnectCapMs":
		return DefaultLinkCapMs, nil
	case "falcon.maxFailures":
		return DefaultLinkMaxFailures, nil
	case "falcon.reprobeMs":
		return DefaultLinkReprobeMs, nil
	case "falcon.minUpMs":
		return DefaultLinkMinUpMs, nil
	}
	return nil, fmt.Errorf("unknown defaults key %q", key)
}
