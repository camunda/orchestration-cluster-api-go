package camunda

import (
	"errors"
	"os"
	"regexp"
	"testing"
	"time"
)

// TestDocumentedRetryConfigTakesEffect loads the retry settings under the exact
// names the README documents and asserts that every value reaches Config, so a
// documented name that the code does not read cannot leave the settings at
// their defaults unnoticed.
func TestDocumentedRetryConfigTakesEffect(t *testing.T) {
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	documented := map[string]bool{}
	for _, m := range regexp.MustCompile("`(CAMUNDA_[A-Z0-9_]*RETRY[A-Z0-9_]*)`").FindAllStringSubmatch(string(readme), -1) {
		documented[m[1]] = true
	}
	example := map[string]string{
		"CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS":       "7",
		"CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS":      "150",
		"CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS":       "4000",
		"CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE": "true",
		"CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME":         "true",
		"CAMUNDA_JOB_COMMAND_RETRY_UNFENCED":        "within-lease",
		"CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS": "3000",
	}
	for k := range documented {
		if _, ok := example[k]; !ok {
			t.Errorf("README documents retry variable %s, which this test (and the SDK) does not know", k)
		}
	}
	for k := range example {
		if !documented[k] {
			t.Errorf("retry variable %s is read but not documented in README.md", k)
		}
	}
	environ := []string{}
	for k, v := range example {
		environ = append(environ, k+"="+v)
	}
	if err := checkUnknownRetryKeys(environ); err != nil {
		t.Fatalf("documented retry keys rejected: %v", err)
	}
	cfg, err := loadConfig(func(string) string { return "" }, example)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Retry.MaxAttempts != 7 || cfg.Retry.BaseDelay != 150*time.Millisecond || cfg.Retry.MaxDelay != 4*time.Second {
		t.Errorf("retry backoff not applied: %+v", cfg.Retry)
	}
	if !cfg.RetryInitiationBackpressure || !cfg.RetryUnknownOutcome {
		t.Errorf("retry toggles not applied: initiation=%v unknown=%v", cfg.RetryInitiationBackpressure, cfg.RetryUnknownOutcome)
	}
	if cfg.JobCommandRetry.UnfencedFailAndError != UnfencedRetryWithinLease || cfg.JobCommandRetry.LeaseMargin != 3*time.Second {
		t.Errorf("job command retry not applied: %+v", cfg.JobCommandRetry)
	}
}

func TestUnknownRetryKeyIsRejected(t *testing.T) {
	for _, k := range []string{"CAMUNDA_SDK_RETRY_MAX_ATTEMPTS", "CAMUNDA_SDK_RETRY_BASE_DELAY_MS", "CAMUNDA_JOB_COMMAND_RETRY_TYPO"} {
		err := checkUnknownRetryKeys([]string{k + "=5", "OTHER_RETRY=1", "CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS=3", "CAMUNDA_SDK_RETRY_EMPTY="})
		if !errors.Is(err, ErrConfig) {
			t.Errorf("%s: want ErrConfig, got %v", k, err)
		}
	}
	if err := checkUnknownRetryKeys([]string{"CAMUNDA_SDK_RETRY_TYPO=", "NOT_CAMUNDA_RETRY=1", "CAMUNDA_CLIENT_RETRY_MAX=3", "CAMUNDA_RETRY_INITIATION_BACKPRESSURE=true"}); err != nil {
		t.Errorf("empty or foreign keys must pass: %v", err)
	}
}

func TestLoadConfigRejectsUnknownRetryEnv(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_MAX_ATTEMPTS", "9")
	if _, err := LoadConfig(); !errors.Is(err, ErrConfig) {
		t.Fatalf("want ErrConfig, got %v", err)
	}
}
