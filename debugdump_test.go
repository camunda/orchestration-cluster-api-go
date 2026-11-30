package camunda_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v10/client"
)

// TestDebugDumpRedactsCredentials is the regression guard for code scanning alert
// go/clear-text-logging (#1). With Configuration.Debug set, the generated client
// logs every request and response. It must log neither a credential header nor a
// request or response body (a createUser password, resolved secret values), while
// the request that is sent, and the response the caller reads, stay unchanged.
func TestDebugDumpRedactsCredentials(t *testing.T) {
	const (
		bearer       = "bearer-secret-token"
		basicPass    = "basic-secret-password"
		proxyCreds   = "proxy-secret-creds"
		cookie       = "session=cookie-secret-value"
		setCookie    = "session=set-cookie-secret-value; HttpOnly"
		userPassword = "user-plaintext-password"
		responseName = "response-body-secret"
	)
	respBody := `{"username":"demo-user","name":"` + responseName + `","email":null}`

	var gotAuth, gotProxyAuth, gotCookie, gotPassword string
	var gotBodyLen int
	var chunked bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotProxyAuth = r.Header.Get("Proxy-Authorization")
		gotCookie = r.Header.Get("Cookie")
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("server: read request body: %v", err)
		}
		gotBodyLen = len(raw)
		var body camundaapi.UserRequest
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Errorf("server: decode request body: %v", err)
		}
		gotPassword = body.Password
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Set-Cookie", setCookie)
		if !chunked {
			w.Header().Set("Content-Length", fmt.Sprint(len(respBody)))
		}
		w.WriteHeader(http.StatusCreated)
		if chunked {
			// Flushing before the body forces chunked encoding: ContentLength -1.
			w.(http.Flusher).Flush()
		}
		_, _ = io.WriteString(w, respBody)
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
		name         string
		ctx          context.Context
		wantAuth     string
		secret       string
		chunked      bool
		wantRespSize string
	}{
		{
			name:         "bearer token",
			ctx:          context.WithValue(context.Background(), camundaapi.ContextAccessToken, bearer),
			wantAuth:     "Bearer " + bearer,
			secret:       bearer,
			wantRespSize: fmt.Sprintf("[body: %d bytes]", len(respBody)),
		},
		{
			name: "basic auth, chunked response",
			ctx: context.WithValue(context.Background(), camundaapi.ContextBasicAuth,
				camundaapi.BasicAuth{UserName: "demo", Password: basicPass}),
			wantAuth:     "Basic " + base64.StdEncoding.EncodeToString([]byte("demo:"+basicPass)),
			secret:       base64.StdEncoding.EncodeToString([]byte("demo:" + basicPass)),
			chunked:      true,
			wantRespSize: "[body omitted]",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged.Reset()
			gotAuth, gotProxyAuth, gotCookie, gotPassword, gotBodyLen = "", "", "", "", 0
			chunked = tc.chunked

			cfg := camundaapi.NewConfiguration()
			cfg.Servers = camundaapi.ServerConfigurations{{URL: srv.URL}}
			cfg.Debug = true
			cfg.AddDefaultHeader("Proxy-Authorization", "Basic "+proxyCreds)
			cfg.AddDefaultHeader("Cookie", cookie)
			c := camundaapi.NewAPIClient(cfg)

			userReq := camundaapi.NewUserRequest(userPassword, camundaapi.Username("demo-user"))
			res, httpRes, err := c.UserAPI.CreateUser(tc.ctx).UserRequest(*userReq).Execute()
			if err != nil {
				t.Fatalf("CreateUser: %v", err)
			}

			// The request that was sent and the response that was read are intact.
			if gotAuth != tc.wantAuth {
				t.Errorf("server got Authorization %q, want %q", gotAuth, tc.wantAuth)
			}
			if gotProxyAuth != "Basic "+proxyCreds || gotCookie != cookie {
				t.Errorf("server got Proxy-Authorization %q, Cookie %q", gotProxyAuth, gotCookie)
			}
			if gotPassword != userPassword {
				t.Errorf("server got request body password %q, want %q", gotPassword, userPassword)
			}
			if res == nil || res.GetName() != responseName {
				t.Errorf("decoded response %+v, want name %q", res, responseName)
			}
			if raw, err := io.ReadAll(httpRes.Body); err != nil || string(raw) != respBody {
				t.Errorf("response body %q (err %v), want %q", raw, err, respBody)
			}
			if got := httpRes.Header.Get("Set-Cookie"); got != setCookie {
				t.Errorf("response Set-Cookie %q, want %q", got, setCookie)
			}

			out := logged.String()
			// The dumps were logged, or this test would pass vacuously.
			for _, want := range []string{
				"POST /users", "201 Created", "Authorization: REDACTED", "Set-Cookie: REDACTED",
				fmt.Sprintf("[body: %d bytes]", gotBodyLen), tc.wantRespSize,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("debug log missing %q:\n%s", want, out)
				}
			}
			for _, secret := range []string{
				tc.secret, proxyCreds, "cookie-secret-value", "set-cookie-secret-value",
				userPassword, responseName,
			} {
				if strings.Contains(out, secret) {
					t.Errorf("debug log leaks %q:\n%s", secret, out)
				}
			}
		})
	}
}
