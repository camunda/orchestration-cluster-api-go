"""Hook 12 — mark every error the generated client raises before sending as pre-send.

A REST job command whose error is not provably pre-send is classed "outcome
unknown" (it may have been applied), so the worker sends no follow-up failJob and
the job only comes back after its timeout. The generated client can fail before
the HTTP send in many places: server resolution (``ServerURLWithContext``),
parameter validation (``reportError``), ``prepareRequest`` (body serialization,
multipart/form building, URL parsing) and, with ``Configuration.Debug`` on, the
request dump in ``callAPI``. Marking them path by path kept missing some.

So this hook marks them at one choke point, by what they have in common: the
request never reached ``HTTPClient.Do``.

* Every ``<Op>Execute`` method is renamed ``<op>ExecuteUnmarked`` and replaced by
  a wrapper that puts a send probe in the request context, calls it, and passes
  the error through ``markUnsent``, which marks it pre-send unless the probe fired.
* ``callAPI`` fires the probe immediately before ``HTTPClient.Do``. Errors from
  ``Do`` itself (and anything after it) are left to the transport chain, which
  marks the provably pre-send ones (failed token fetch, failed TLS handshake).
* The same choke point attributes every post-send error to the request sent
  (``sdkRequestError``, with an ``SDKRequest() (method, url string)`` method), so
  the worker recognises a handler's own job command by attribution, not by
  matching the URL of any transport error the handler returns.

* The transport chain also records on the probe whether the last attempt was
  provably not sent (``SDKSetNotSent``, called by ``internal/retry.PreSendTracer``).
  ``http.Client`` drops the transport's error, and its pre-send mark, when its own
  ``Timeout`` expires; ``SDKRequestNotSent`` on the error keeps that evidence.

``preSendError`` has a ``PreSend() bool`` method, the interface
``internal/retry.IsPreSendError`` recognises; the client does not import
``internal/retry``. The wrapper unwraps, so ``errors.Is`` / ``errors.As`` on the
original error (for example ``*GenericOpenAPIError``) keep working.
"""
from __future__ import annotations

import re
from pathlib import Path

_DO = "\tresp, err := c.cfg.HTTPClient.Do(request)\n"
_DO_PROBED = (
    "\t// Everything before this point is pre-send; see markUnsent.\n"
    "\tprobe, _ := request.Context().Value(sendProbeKey{}).(*sendProbe)\n"
    "\tif p := probe; p != nil {\n"
    "\t\tp.sent = true\n"
    "\t\tp.ctx = request.Context()\n"
    "\t\tp.method = request.Method\n"
    "\t\tif request.URL != nil {\n"
    "\t\t\tp.url = request.URL.String()\n"
    "\t\t}\n"
    "\t\t// Only a job command carries a lease token: skip the body scan for\n"
"\t\t// every other request (e.g. large deployment uploads).\n"
"\t\tif request.Method == http.MethodPost && request.URL != nil && strings.Contains(request.URL.Path, \"/jobs/\") {\n"
"\t\t\tp.leaseToken, p.tokenKnown = requestLeaseToken(request)\n"
"\t\t} else {\n"
"\t\t\tp.tokenKnown = true\n"
"\t\t}\n"
    "\t}\n"
    "\tresp, err := c.cfg.HTTPClient.Do(request)\n"
    "\tif probe != nil && resp != nil {\n"
    "\t\tprobe.status = resp.StatusCode\n"
    "\t}\n"
)

_CALL_API = "// callAPI do the request.\n"

_HELPERS = """\
// preSendError marks an error raised before the request was sent. Its PreSend
// method is what internal/retry.IsPreSendError looks for.
type preSendError struct{ err error }

func (e *preSendError) Error() string { return e.err.Error() }
func (e *preSendError) Unwrap() error { return e.err }
func (e *preSendError) PreSend() bool { return true }

// markPreSend wraps err to record that the request was never sent. nil stays
// nil, and an error already marked is returned as is.
func markPreSend(err error) error {
	if err == nil {
		return nil
	}
	var p interface{ PreSend() bool }
	if errors.As(err, &p) && p.PreSend() {
		return err
	}
	return &preSendError{err: err}
}

// sendProbeKey is the context key of the send probe. It is an alias of an
// unnamed type, so internal/retry can look the probe up without an import
// (see setNotSent there).
type sendProbeKey = struct{ SDKSendProbe struct{} }

// sendProbe records whether callAPI handed the request to HTTPClient.Do, the
// method and URL of the request it sent, and the HTTP status it got back (0
// when no response arrived).
type sendProbe struct {
	sent   bool
	method string
	url    string
	status int
	// leaseToken is the jobLeaseToken of the request sent, when tokenKnown
	// (its body could be re-read). It travels with the request context, so
	// the error of a job command carries the activation it targeted on every
	// client path (SDK, custom and raw HTTP clients alike).
	leaseToken string
	tokenKnown bool
	// ctx is the context of the request sent: it tells the SDK which job
	// command trace (if any) recorded the request.
	ctx context.Context
	// notSent is set when the transport proved that the request was not sent.
	// Unlike the transport's error, it survives http.Client.Timeout.
	notSent atomic.Bool
}

// SDKSetNotSent records whether the transport proved that the request was
// not sent.
func (p *sendProbe) SDKSetNotSent(notSent bool) { p.notSent.Store(notSent) }

// requestLeaseToken returns the jobLeaseToken in req's body, and whether the
// body could be read at all. A request without a body, or a readable body
// without a token, reports "" and true.
func requestLeaseToken(req *http.Request) (string, bool) {
	if req.Body == nil || req.Body == http.NoBody {
		return "", true
	}
	if req.GetBody == nil {
		return "", false
	}
	body, err := req.GetBody()
	if err != nil || body == nil {
		return "", false
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		return "", false
	}
	if !bytes.Contains(data, []byte(`"jobLeaseToken"`)) {
		return "", true
	}
	var b struct {
		JobLeaseToken *string `json:"jobLeaseToken"`
	}
	if json.Unmarshal(data, &b) != nil {
		return "", false
	}
	if b.JobLeaseToken == nil {
		return "", true
	}
	return *b.JobLeaseToken, true
}

// sdkRequestError attributes an error to a request this client sent. Its
// SDKRequest method lets the SDK tell an error from its own request (for
// example a job command a handler sent) from one a handler got elsewhere.
type sdkRequestError struct {
	err        error
	leaseToken string
	tokenKnown bool
	method     string
	url    string
	status int
	ctx    context.Context
	notSent bool
}

func (e *sdkRequestError) Error() string { return e.err.Error() }
func (e *sdkRequestError) Unwrap() error { return e.err }

// SDKRequest returns the method and URL of the request that produced the error.
func (e *sdkRequestError) SDKRequest() (method, url string) { return e.method, e.url }

// SDKResponseStatus returns the HTTP status of the response the request got,
// or 0 when no response arrived.
func (e *sdkRequestError) SDKResponseStatus() int { return e.status }

// SDKRequestLeaseToken returns the jobLeaseToken the request carried, and
// whether it is known: the identity of the job activation the error belongs to.
func (e *sdkRequestError) SDKRequestLeaseToken() (string, bool) { return e.leaseToken, e.tokenKnown }

// SDKRequestContext returns the context the request was sent with, so the SDK
// can tell which job command trace (if any) recorded it.
func (e *sdkRequestError) SDKRequestContext() context.Context { return e.ctx }

// SDKRequestNotSent reports whether the transport proved that the request was
// not sent, also when http.Client replaced the transport's error.
func (e *sdkRequestError) SDKRequestNotSent() bool { return e.notSent }

// SDKRequestSentWith reports whether ctx is (or derives from) the context of
// the request that produced the error. The HTTP client may wrap the request's
// context (e.g. with its Timeout deadline) before a transport sees it, so a
// transport-side context is matched by the call's own send probe, not by
// identity.
func (e *sdkRequestError) SDKRequestSentWith(ctx context.Context) bool {
	if ctx == nil || e.ctx == nil {
		return false
	}
	p, _ := e.ctx.Value(sendProbeKey{}).(*sendProbe)
	return p != nil && ctx.Value(sendProbeKey{}) == p
}

// withSendProbe returns ctx carrying a fresh send probe. A nil ctx (which
// prepareRequest tolerates) becomes context.Background().
func withSendProbe(ctx context.Context) (context.Context, *sendProbe) {
	if ctx == nil {
		ctx = context.Background()
	}
	p := &sendProbe{}
	return context.WithValue(ctx, sendProbeKey{}, p), p
}

// markUnsent is the single choke point for pre-send errors: every Execute
// method passes its error through it. An error returned before callAPI reached
// HTTPClient.Do (server resolution, validation, prepareRequest, the Debug
// request dump, ...) proves the request was never sent, so it is marked
// pre-send. An error after the send is attributed to the request sent.
func markUnsent(p *sendProbe, err error) error {
	if err == nil {
		return nil
	}
	if !p.sent {
		return markPreSend(err)
	}
	var a interface{ SDKRequest() (string, string) }
	if errors.As(err, &a) {
		return err
	}
	return &sdkRequestError{err: err, method: p.method, url: p.url, status: p.status, notSent: p.notSent.Load(),
		leaseToken: p.leaseToken, tokenKnown: p.tokenKnown, ctx: p.ctx}
}

"""

_EXECUTE = re.compile(
    r"^func \(a \*(?P<svc>\w+)\) (?P<op>\w+)Execute\(r (?P<req>\w+)\) \((?P<ret>[^)]*)\) \{\n",
    re.M,
)


def _lower_first(s: str) -> str:
    return s[:1].lower() + s[1:]


def _wrap_execute(m: re.Match) -> str:
    svc, op, req, ret = m.group("svc"), m.group("op"), m.group("req"), m.group("ret")
    arity = len([p for p in ret.split(",") if p.strip()])
    inner = f"{_lower_first(op)}ExecuteUnmarked"
    if arity == 2:
        call = (
            f"\tresp, err := a.{inner}(r)\n"
            "\treturn resp, markUnsent(probe, err)\n"
        )
    elif arity == 3:
        call = (
            f"\tv, resp, err := a.{inner}(r)\n"
            "\treturn v, resp, markUnsent(probe, err)\n"
        )
    else:
        raise RuntimeError(f"unexpected Execute signature for {op}: ({ret})")
    return (
        f"func (a *{svc}) {op}Execute(r {req}) ({ret}) {{\n"
        "\tvar probe *sendProbe\n"
        "\tr.ctx, probe = withSendProbe(r.ctx)\n"
        f"{call}"
        "}\n\n"
        f"func (a *{svc}) {inner}(r {req}) ({ret}) {{\n"
    )


def _replace_once(text: str, old: str, new: str, path: Path) -> str:
    count = text.count(old)
    if count != 1:
        raise RuntimeError(f"expected exactly one {old.strip()!r} in {path.name}, found {count}")
    return text.replace(old, new)


def run(ctx) -> None:
    client_dir: Path = ctx["client_dir"]
    path = client_dir / "client.go"
    text = path.read_text(encoding="utf-8")
    if "func markUnsent(" in text:
        print("    pre-send errors already marked")
        return
    text = _replace_once(text, _DO, _DO_PROBED, path)
    text = _replace_once(text, '\t"strings"\n', '\t"strings"\n\t"sync/atomic"\n', path)
    text = _replace_once(text, _CALL_API, _HELPERS + _CALL_API, path)
    path.write_text(text, encoding="utf-8")

    wrapped = 0
    for api in sorted(client_dir.glob("api_*.go")):
        src = api.read_text(encoding="utf-8")
        out, n = _EXECUTE.subn(_wrap_execute, src)
        if n:
            api.write_text(out, encoding="utf-8")
            wrapped += n
    if wrapped == 0:
        raise RuntimeError("no Execute methods found to wrap")
    print(f"    marked pre-send errors of {wrapped} Execute methods at callAPI's send point")
