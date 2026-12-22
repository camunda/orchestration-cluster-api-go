package retry

import (
	"context"
	"errors"
)

// ErrAdmissionCutoff is returned, never sent, for an unfenced job command
// that waited for a transport-pool slot past its lease cutoff or until a
// newer activation of its job was known: sending it then could act on the
// newer activation.
var ErrAdmissionCutoff = errors.New("job command not sent: lease cutoff passed or job re-activated while waiting for a transport pool slot")

type admissionCheckKey struct{}

// WithAdmissionCheck attaches a check the transport pool runs right after it
// admits the request and before it forwards it (see CheckAdmission).
func WithAdmissionCheck(ctx context.Context, check func() error) context.Context {
	return context.WithValue(ctx, admissionCheckKey{}, check)
}

// CheckAdmission runs the admission check the job-command retry loop attached
// to ctx, if any. The transport pool calls it once a slot is admitted, so a
// command that blocked in the pool is rechecked against its cutoff before it
// is sent. A non-nil error means the request must not be sent.
func CheckAdmission(ctx context.Context) error {
	if check, ok := ctx.Value(admissionCheckKey{}).(func() error); ok && check != nil {
		return check()
	}
	return nil
}
