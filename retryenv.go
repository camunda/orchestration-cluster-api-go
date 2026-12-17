package camunda

import (
	"sort"
	"strings"
)

// checkUnknownRetryKeys rejects a set variable in the SDK's own namespaces
// (CAMUNDA_SDK_* or CAMUNDA_JOB_COMMAND_*) whose name contains RETRY but that the SDK does not read (not in [ConfigSchema]), for example
// CAMUNDA_SDK_RETRY_MAX_ATTEMPTS instead of CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS.
// Such a typo would otherwise leave the retry settings silently at their
// defaults. Other CAMUNDA_* variables (for example the Java/Spring client's
// CAMUNDA_CLIENT_*) belong to other tools and are ignored. environ holds KEY=VALUE entries as returned by [os.Environ].
func checkUnknownRetryKeys(environ []string) error {
	known := make(map[string]bool)
	for _, f := range ConfigSchema {
		for _, k := range f.Keys {
			known[k] = true
		}
	}
	var unknown []string
	for _, kv := range environ {
		k, v, _ := strings.Cut(kv, "=")
		if strings.TrimSpace(v) == "" || (!strings.HasPrefix(k, "CAMUNDA_SDK_") && !strings.HasPrefix(k, "CAMUNDA_JOB_COMMAND_")) || !strings.Contains(k, "RETRY") || known[k] {
			continue
		}
		unknown = append(unknown, k)
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return configErrorf("unknown retry environment variable(s) %s: the SDK does not read them (retry settings: CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS, CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS, CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS, CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE, CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME, CAMUNDA_JOB_COMMAND_RETRY_UNFENCED, CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS)", strings.Join(unknown, ", "))
}
