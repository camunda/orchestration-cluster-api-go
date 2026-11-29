package camunda_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// TestDebugDumpRedactsCredentials is the regression guard for code scanning alert
// go/clear-text-logging (#1). With Configuration.Debug set, the generated client
// logs every request and response. It must not log a credential header, while the
// request that is sent, and the response the caller reads, stay unchanged.
func TestDebugDumpRedactsCredentials(t *testing.T) {
	const (
		bearer     = "bearer-secret-token"
		basicPass  = "basic-secret-password"
		proxyCreds = "proxy-secret-creds"
		cookie     = "session=cookie-secret-value"
		setCookie  = "session=set-cookie-secret-value; HttpOnly"
		tenantName = "Acme tenant"
	)

	var gotAuth, gotProxyAuth, gotCookie, gotName string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotProxyAuth = r.Header.Get("Proxy-Authorization")
		gotCookie = r.Header.Get("Cookie")
		var body camundaapi.TenantCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("server: decode request body: %v", err)
		}
		gotName = body.Name
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Set-Cookie", setCookie)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"tenantKey":"1","tenantId":"acme","name":"Acme tenant","description":"d"}`)
	}))
	defer srv.Close()

	var logged bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&logged)
	defer func() {
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	}()

	for _, tc := range []struct {
		name     string
		ctx      context.Context
		wantAuth string
		secret   string
	}{
		{
			name:     "bearer token",
			ctx:      context.WithValue(context.Background(), camundaapi.ContextAccessToken, bearer),
			wantAuth: "Bearer " + bearer,
			secret:   bearer,
		},
		{
			name: "basic auth",
			ctx: context.WithValue(context.Background(), camundaapi.ContextBasicAuth,
				camundaapi.BasicAuth{UserName: "demo", Password: basicPass}),
			wantAuth: "Basic " + base64.StdEncoding.EncodeToString([]byte("demo:"+basicPass)),
			secret:   base64.StdEncoding.EncodeToString([]byte("demo:" + basicPass)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged.Reset()
			gotAuth, gotProxyAuth, gotCookie, gotName = "", "", "", ""

			cfg := camundaapi.NewConfiguration()
			cfg.Servers = camundaapi.ServerConfigurations{{URL: srv.URL}}
			cfg.Debug = true
			cfg.AddDefaultHeader("Proxy-Authorization", "Basic "+proxyCreds)
			cfg.AddDefaultHeader("Cookie", cookie)
			c := camundaapi.NewAPIClient(cfg)

			res, httpRes, err := c.TenantAPI.CreateTenant(tc.ctx).
				TenantCreateRequest(*camundaapi.NewTenantCreateRequest(camundaapi.TenantId("acme"), tenantName)).
				Execute()
			if err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}

			// The request that was sent and the response that was read are intact.
			if gotAuth != tc.wantAuth {
				t.Errorf("server got Authorization %q, want %q", gotAuth, tc.wantAuth)
			}
			if gotProxyAuth != "Basic "+proxyCreds || gotCookie != cookie {
				t.Errorf("server got Proxy-Authorization %q, Cookie %q", gotProxyAuth, gotCookie)
			}
			if gotName != tenantName {
				t.Errorf("server got request body name %q, want %q", gotName, tenantName)
			}
			if res == nil || res.GetName() != tenantName {
				t.Errorf("decoded response %+v, want name %q", res, tenantName)
			}
			if got := httpRes.Header.Get("Set-Cookie"); got != setCookie {
				t.Errorf("response Set-Cookie %q, want %q", got, setCookie)
			}

			out := logged.String()
			// The dumps were logged, or this test would pass vacuously.
			for _, want := range []string{"POST /tenants", tenantName, "201 Created", "Authorization: REDACTED", "Set-Cookie: REDACTED"} {
				if !strings.Contains(out, want) {
					t.Errorf("debug log missing %q:\n%s", want, out)
				}
			}
			for _, secret := range []string{tc.secret, proxyCreds, "cookie-secret-value", "set-cookie-secret-value"} {
				if strings.Contains(out, secret) {
					t.Errorf("debug log leaks credential %q:\n%s", secret, out)
				}
			}
		})
	}
}
