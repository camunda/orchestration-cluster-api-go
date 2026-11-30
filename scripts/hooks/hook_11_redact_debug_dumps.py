"""Hook 11 — keep credentials and bodies out of the generated client's Debug dumps.

With ``Configuration.Debug`` set, openapi-generator's ``callAPI`` logs every request
with ``httputil.DumpRequestOut(request, true)`` and every response with
``httputil.DumpResponse(resp, true)``: headers and bodies verbatim. That put the
``Authorization`` header added for ``ContextAccessToken`` / ``ContextBasicAuth`` (and
any ``Proxy-Authorization``, ``Cookie`` or ``Set-Cookie``) in the log, and the bodies
too: the plaintext password of a createUser / updateUser request, the resolved values
of a resolveSecrets response (code scanning alert go/clear-text-logging,
https://github.com/camunda/orchestration-cluster-api-go/security/code-scanning/1).

This hook routes both dumps through helpers that dump only the headers of a copy of
the request / response, with credential header values replaced by ``REDACTED``, and
log the body's size (its ``ContentLength``; ``[body omitted]`` when that is unknown)
instead of its contents. Masking secret fields inside the body was not chosen: a list
of field names can always miss one. The copy never holds the real body, so nothing
reads it: the request that is sent and the response handed back are unchanged.
OAuth token requests do not go through this client (``internal/auth`` sends them on
its own ``http.Client``).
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

// debugDumpBodySize describes a body the Debug dump leaves out: its size when that
// is known, without reading it.
func debugDumpBodySize(contentLength int64, known bool) string {
	if !known {
		return "[body omitted]"
	}
	return fmt.Sprintf("[body: %d bytes]", contentLength)
}

// redactedDumpRequestOut is httputil.DumpRequestOut of the request's headers, with
// the credential headers redacted, followed by the body's size. The body is never
// logged. The request that is sent is unchanged.
func redactedDumpRequestOut(request *http.Request) ([]byte, error) {
	dumpReq := request.Clone(request.Context())
	dumpReq.Header = redactDebugDumpHeaders(request.Header)
	noBody := request.Body == nil || request.Body == http.NoBody
	// The copy gets an empty stand-in for the body, so the dump never touches the
	// real one. DumpRequestOut(..., false) swaps it for a dummy of ContentLength
	// bytes, which keeps the Content-Length / Transfer-Encoding headers accurate.
	dumpReq.GetBody = nil
	if !noBody {
		dumpReq.Body = io.NopCloser(strings.NewReader(""))
	}
	dump, err := httputil.DumpRequestOut(dumpReq, false)
	if err != nil {
		return nil, err
	}
	// For a client request a ContentLength of 0 with a body means "unknown".
	size := debugDumpBodySize(request.ContentLength, noBody || request.ContentLength > 0)
	return append(dump, size...), nil
}

// redactedDumpResponse is httputil.DumpResponse of the response's headers, with the
// credential headers redacted, followed by the body's size. The body is never
// logged. The response handed back to the caller is unchanged.
func redactedDumpResponse(resp *http.Response) ([]byte, error) {
	dumpResp := *resp
	dumpResp.Header = redactDebugDumpHeaders(resp.Header)
	dumpResp.Body = http.NoBody
	dump, err := httputil.DumpResponse(&dumpResp, false)
	if err != nil {
		return nil, err
	}
	return append(dump, debugDumpBodySize(resp.ContentLength, resp.ContentLength >= 0)...), nil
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
    if "func debugDumpBodySize(" in text:
        print("    client.go Debug dumps already redact credentials and omit bodies")
        return
    text = _replace_once(text, _REQUEST_DUMP, "\t\tdump, err := redactedDumpRequestOut(request)\n", path)
    text = _replace_once(text, _RESPONSE_DUMP, "\t\tdump, err := redactedDumpResponse(resp)\n", path)
    text = _replace_once(text, _CALL_API, _HELPERS + _CALL_API, path)
    path.write_text(text, encoding="utf-8")
    print("    redacted credential headers and omitted bodies in the client.go Debug request/response dumps")
