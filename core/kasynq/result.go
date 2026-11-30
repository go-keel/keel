package kasynq

import (
	"context"
	"errors"

	"github.com/hibiken/asynq"
)

// HandlerResult is a task handler's disposition of one run, built only with OK, RetryLater or Failed: the same three
// outcomes, with the same names, as an event handler's in knats. The error given to RetryLater and Failed is the
// task's last error in asynq, so an operator looking at an archived task sees why it was given up.
type HandlerResult struct {
	kind resultKind
	err  error
}

type resultKind int

const (
	// resultInvalid is the zero HandlerResult, which no constructor returns; it is retried like RetryLater.
	resultInvalid resultKind = iota
	resultOK
	resultRetryLater
	resultFailed
)

// OK: processed successfully; the task is done.
func OK() HandlerResult { return HandlerResult{kind: resultOK} }

// RetryLater: processing failed, run it again per the task's retry policy (MaxRetry, the backoff). When the retries
// run out, the task is archived with err as its last error.
func RetryLater(err error) HandlerResult { return HandlerResult{kind: resultRetryLater, err: err} }

// Failed: processing failed and retrying will not help (a payload the business rejects, a target that no longer
// exists); the task is archived at once with err as its last error, without spending its retries.
func Failed(err error) HandlerResult { return HandlerResult{kind: resultFailed, err: err} }

// String names the result the way it was built, with its error: "OK", "RetryLater: <err>" or "Failed: <err>". Tests of
// a handler compare it, since two results built from different error values are not ==.
func (r HandlerResult) String() string {
	name := map[resultKind]string{resultOK: "OK", resultRetryLater: "RetryLater", resultFailed: "Failed"}[r.kind]
	switch {
	case r.kind == resultInvalid:
		return "invalid zero HandlerResult"
	case r.err == nil || r.kind == resultOK:
		return name
	}
	return name + ": " + r.err.Error()
}

// asynqError is what the asynq handler returns for the result: nil is done, an error is retried per the retry
// policy, and an error carrying asynq.SkipRetry is archived at once.
func (r HandlerResult) asynqError() error {
	switch r.kind {
	case resultOK:
		return nil
	case resultFailed:
		return errors.Join(orReason(r.err, "handler gave up"), asynq.SkipRetry)
	case resultRetryLater:
		return orReason(r.err, "handler asked to retry")
	default:
		return errors.New("handler returned the zero HandlerResult; build it with OK, RetryLater or Failed")
	}
}

func orReason(err error, fallback string) error {
	if err == nil {
		return errors.New(fallback + " (no error given)")
	}
	return err
}

// DeliveryInfo is the read-only information about one run of a task, handed to its handler.
type DeliveryInfo struct {
	// RetryAttempts is the number of retries so far, 0 on the first run; business code uses it to decide when to give
	// up (Failed) instead of asking for another retry.
	RetryAttempts int
	// TaskID is the task's ID, unchanged across retries, usable as a deduplication key. A task enqueued with TaskID
	// carries that ID.
	TaskID string
}

func deliveryInfo(ctx context.Context) DeliveryInfo {
	n, _ := asynq.GetRetryCount(ctx)
	id, _ := asynq.GetTaskID(ctx)
	return DeliveryInfo{RetryAttempts: n, TaskID: id}
}
