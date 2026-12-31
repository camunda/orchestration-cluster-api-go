package camunda

import (
	"strings"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// This file is the adapter over contract.ResolveDefault: every configuration
// default the contract defines (spec/defaults.json) is resolved by the kernel,
// from the environment lookup the caller passes, and only converted here.

// resolveKernelDefault resolves one spec key as a T. An environment value the
// contract rejects is an ErrConfig.
func resolveKernelDefault[T any](key string, get func(...string) string) (T, error) {
	var zero T
	v, err := contract.ResolveDefault(key, func(name string) string {
		v := get(name)
		if name == contract.EnvJobCommandRetryUnfenced {
			// The contract's images are lower case; the SDK accepts any case.
			v = strings.ToLower(v)
		}
		return v
	})
	if err != nil {
		return zero, configErrorf("%v", err)
	}
	t, ok := v.(T)
	if !ok {
		return zero, configErrorf("contract default %s is a %T, not a %T", key, v, zero)
	}
	return t, nil
}

// contractDefault returns a spec key's value with no configuration at all. The
// keys are literals in this package, so a failure is a programming error.
func contractDefault(key string) int {
	v, err := resolveKernelDefault[int](key, func(...string) string { return "" })
	if err != nil {
		panic(err)
	}
	return v
}

// contractDefaultMs is contractDefault for a duration key.
func contractDefaultMs(key string) time.Duration {
	return time.Duration(contractDefault(key)) * time.Millisecond
}

// resolveInitiation reads the opt-in initiation limiter settings.
func resolveInitiation(get func(...string) string) (InitiationLimit, error) {
	var l InitiationLimit
	var err error
	if l.MaxInFlight, err = resolveKernelDefault[int]("initiation.maxInFlight", get); err != nil {
		return l, err
	}
	overflow, err := resolveKernelDefault[string]("initiation.overflow", get)
	if err != nil {
		return l, err
	}
	l.Block = overflow == "Block"
	waitMs, err := resolveKernelDefault[int]("initiation.maxWaitMs", get)
	l.MaxWait = time.Duration(waitMs) * time.Millisecond
	return l, err
}
