"""Hook 11 — redact credentials from the generated client's Debug dumps.

With ``Configuration.Debug`` set, openapi-generator's ``callAPI`` logs every request
with ``httputil.DumpRequestOut`` and every response with ``httputil.DumpResponse``.
Those dumps include the headers verbatim, so the ``Authorization`` header added for
``ContextAccessToken`` / ``ContextBasicAuth`` (and any ``Proxy-Authorization``,
``Cookie`` or ``Set-Cookie``) reached the log in clear text (code scanning alert
go/clear-text-logging,
https://github.com/camunda/orchestration-cluster-api-go/security/code-scanning/1).

This hook routes both dumps through helpers that dump a copy of the request /
response whose credential header values are replaced with ``REDACTED``. The
request that is sent and the response handed back are unchanged: the copy shares
the body, so the body the dump drains and restores is handed back to the original.
Bodies are logged as before; OAuth token requests do not go through this client
(``internal/auth`` sends them on its own ``http.Client``).
"""
from __future__ import annotations

from pathlib import Path

_REQUEST_DUMP = "\t\tdump, err := httputil.DumpRequestOut(request, true)\n"
_RESPONSE_DUMP = "\t\tdump, err := httputil.DumpResponse(resp, true)\n"
_CALL_API = "// callAPI do the request.\n"

_HELPERS = """\
// debugDumpRedactedHeaders are the headers whose values a Debug dump replaces with
// "REDACTED": credentials sent by the client and session cookies set by the server.
var debugDumpRedactedHeaders = []string{"Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie"}

// redactDebugDumpHeaders returns a copy of h in which every value of a credential
// header is replaced with "REDACTED". h itself is not modified.
func redactDebugDumpHeaders(h http.Header) http.Header {
	redacted := h.Clone()
	for name, values := range redacted {
		for _, sensitive := range debugDumpRedactedHeaders {
			if strings.EqualFold(name, sensitive) {
				masked := make([]string, len(values))
				for i := range masked {
					masked[i] = "REDACTED"
				}
				redacted[name] = masked
				break
			}
		}
	}
	return redacted
}

// redactedDumpRequestOut is httputil.DumpRequestOut(request, true) with the
// credential headers redacted. The request that is sent is unchanged.
func redactedDumpRequestOut(request *http.Request) ([]byte, error) {
	dumpReq := request.Clone(request.Context())
	dumpReq.Header = redactDebugDumpHeaders(request.Header)
	dump, err := httputil.DumpRequestOut(dumpReq, true)
	// The clone shares the body: the dump drains it and restores a re-readable
	// copy on dumpReq only, so hand that copy back to the request being sent.
	request.Body = dumpReq.Body
	return dump, err
}

// redactedDumpResponse is httputil.DumpResponse(resp, true) with the credential
// headers redacted. The response handed back to the caller is unchanged.
func redactedDumpResponse(resp *http.Response) ([]byte, error) {
	dumpResp := *resp
	dumpResp.Header = redactDebugDumpHeaders(resp.Header)
	dump, err := httputil.DumpResponse(&dumpResp, true)
	// As for the request: restore the re-readable body on the real response.
	resp.Body = dumpResp.Body
	return dump, err
}

"""


def _replace_once(text: str, old: str, new: str, path: Path) -> str:
    count = text.count(old)
    if count != 1:
        raise RuntimeError(f"expected exactly one {old.strip()!r} in {path.name}, found {count}")
    return text.replace(old, new)


def run(ctx) -> None:
    client_dir: Path = ctx["client_dir"]
    path = client_dir / "client.go"
    text = path.read_text(encoding="utf-8")
    if "func redactedDumpRequestOut(" in text:
        print("    client.go Debug dumps already redact credentials")
        return
    text = _replace_once(text, _REQUEST_DUMP, "\t\tdump, err := redactedDumpRequestOut(request)\n", path)
    text = _replace_once(text, _RESPONSE_DUMP, "\t\tdump, err := redactedDumpResponse(resp)\n", path)
    text = _replace_once(text, _CALL_API, _HELPERS + _CALL_API, path)
    path.write_text(text, encoding="utf-8")
    print("    redacted credential headers in the client.go Debug request/response dumps")
