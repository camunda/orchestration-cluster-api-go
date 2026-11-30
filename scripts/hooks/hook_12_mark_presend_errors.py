"""Hook 12 — mark errors the generated client raises before sending as pre-send.

A REST job command whose error is not provably pre-send is classed "outcome
unknown" (it may have been applied), so the worker sends no follow-up failJob and
the job only comes back after its timeout. Two errors in the generated client are
raised before the HTTP send yet carried no marker:

* ``prepareRequest`` failures (body serialization, multipart/form building, URL
  parsing), and
* ``ServerURLWithContext`` (server-selection) failures in every ``api_*.go``
  operation, raised before ``prepareRequest`` (reached e.g. with
  ``Configuration.Debug`` set, when the activated-job helpers use the generated
  client), and
* the ``Configuration.Debug`` request dump in ``callAPI`` (``redactedDumpRequestOut``,
  added by hook 11), which runs before ``HTTPClient.Do``.

This hook wraps both in a ``preSendError`` with a ``PreSend() bool`` method, the
interface ``internal/retry.IsPreSendError`` recognises. The wrapper unwraps, so
``errors.Is`` / ``errors.As`` on the original error keep working. The client does
not import ``internal/retry``: the marker is matched by method, not by type.
"""
from __future__ import annotations

import re
from pathlib import Path

_DEBUG_DUMP = (
    "\t\tdump, err := redactedDumpRequestOut(request)\n"
    "\t\tif err != nil {\n"
    "\t\t\treturn nil, err\n"
)
_DEBUG_DUMP_MARKED = (
    "\t\tdump, err := redactedDumpRequestOut(request)\n"
    "\t\tif err != nil {\n"
    "\t\t\treturn nil, markPreSend(err)\n"
)
_PREPARE = "// prepareRequest build the request\nfunc (c *APIClient) prepareRequest(\n"
_PREPARE_RENAMED = (
    "// prepareRequestUnmarked builds the request; prepareRequest marks its errors pre-send.\n"
    "func (c *APIClient) prepareRequestUnmarked(\n"
)

_HELPERS = """\
// preSendError marks an error raised before the request was sent. Its PreSend
// method is what internal/retry.IsPreSendError looks for.
type preSendError struct{ err error }

func (e *preSendError) Error() string { return e.err.Error() }
func (e *preSendError) Unwrap() error { return e.err }
func (e *preSendError) PreSend() bool { return true }

// markPreSend wraps err to record that the request was never sent. nil stays nil.
func markPreSend(err error) error {
	if err == nil {
		return nil
	}
	return &preSendError{err: err}
}

// prepareRequest build the request. Every error it returns happened before the
// request was sent, so it is marked pre-send.
func (c *APIClient) prepareRequest(
	ctx context.Context,
	path string, method string,
	postBody interface{},
	headerParams map[string]string,
	queryParams url.Values,
	formParams url.Values,
	formFiles []formFile) (*http.Request, error) {
	req, err := c.prepareRequestUnmarked(ctx, path, method, postBody, headerParams, queryParams, formParams, formFiles)
	if err != nil {
		return nil, markPreSend(err)
	}
	return req, nil
}

"""


def _replace_once(text: str, old: str, new: str, path: Path) -> str:
    count = text.count(old)
    if count != 1:
        raise RuntimeError(f"expected exactly one {old.strip()!r} in {path.name}, found {count}")
    return text.replace(old, new)


_SERVER_URL_RE = re.compile(
    r"(localBasePath, err := a\.client\.cfg\.ServerURLWithContext\([^\n]*\)\n"
    r"\tif err != nil \{\n\t\treturn [^\n]*?)&GenericOpenAPIError\{error: err\.Error\(\)\}\n"
)


def _mark_server_url_errors(client_dir: Path) -> int:
    total = 0
    for api in sorted(client_dir.glob("api_*.go")):
        text = api.read_text(encoding="utf-8")
        new, n = _SERVER_URL_RE.subn(r"\1markPreSend(&GenericOpenAPIError{error: err.Error()})\n", text)
        unmarked = text.count("ServerURLWithContext(") - n - text.count("markPreSend(&GenericOpenAPIError")
        if unmarked:
            raise RuntimeError(f"{api.name}: {unmarked} ServerURLWithContext call(s) not in the expected shape")
        if n:
            api.write_text(new, encoding="utf-8")
            total += n
    return total


def run(ctx) -> None:
    client_dir: Path = ctx["client_dir"]
    n = _mark_server_url_errors(client_dir)
    print(f"    marked {n} generated server-selection errors pre-send")
    path = client_dir / "client.go"
    text = path.read_text(encoding="utf-8")
    if "func markPreSend(" in text:
        print("    client.go pre-send errors already marked")
        return
    text = _replace_once(text, _DEBUG_DUMP, _DEBUG_DUMP_MARKED, path)
    text = _replace_once(text, _PREPARE, _HELPERS + _PREPARE_RENAMED, path)
    path.write_text(text, encoding="utf-8")
    print("    marked client.go Debug request-dump and prepareRequest errors pre-send")
