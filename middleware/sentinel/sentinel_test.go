package sentinel_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/go-keel/keel/middleware/locale"
	"github.com/go-keel/keel/middleware/metadata"
	"github.com/go-keel/keel/middleware/sentinel"
)

// buildNotFound has the shape of a generated error_reason constructor (v1.ErrorNoteNotFound).
func buildNotFound(format string, args ...any) *kerrors.Error {
	return kerrors.NotFound("NOTE_NOT_FOUND", fmt.Sprintf(format, args...))
}

// OnMessage sends the message in the request's language, keeps the reason from the constructor, and falls back to the
// English text when the language has no translation or the chain has no locale middleware.
func TestGroup_OnMessage(t *testing.T) {
	b := i18n.NewBundle(language.English)
	if err := b.AddMessages(language.MustParse("zh-CN"), &i18n.Message{ID: "NoteNotFound", Other: "笔记不存在。"}); err != nil {
		t.Fatal(err)
	}
	msg := &i18n.Message{ID: "NoteNotFound", Other: "This note does not exist."}
	h := sentinel.NewGroup().OnMessage(errNotFound, msg, buildNotFound).Middleware()(
		func(context.Context, any) (any, error) { return nil, fmt.Errorf("load: %w", errNotFound) })
	run := func(lang string) *kerrors.Error {
		t.Helper()
		ctx := context.Background()
		if lang != "" {
			var err error
			if ctx, err = metadata.Set(ctx, metadata.KeyAcceptLanguage, lang); err != nil {
				t.Fatal(err)
			}
			return kerrors.FromError(func() error { _, err := locale.Server(b)(h)(ctx, nil); return err }())
		}
		_, err := h(ctx, nil)
		return kerrors.FromError(err)
	}
	for lang, want := range map[string]string{"zh-CN": "笔记不存在。", "ja": msg.Other, "": msg.Other} {
		got := run(lang)
		if got.Code != 404 || got.Reason != "NOTE_NOT_FOUND" || got.Message != want {
			t.Errorf("lang %q: got %d %s %q, want 404 NOTE_NOT_FOUND %q", lang, got.Code, got.Reason, got.Message, want)
		}
	}
}

var (
	errNotFound = errors.New("record not found")
	errUnknown  = errors.New("unexpected")
)

func TestGroup_On_Matches(t *testing.T) {
	sg := sentinel.NewGroup().On(errNotFound, sentinel.NotFound("NOT_FOUND"))
	h := sg.Middleware()(func(ctx context.Context, req any) (any, error) {
		return nil, errNotFound
	})
	_, err := h(context.Background(), nil)
	ke := kerrors.FromError(err)
	if ke == nil || ke.Code != 404 {
		t.Fatalf("expected 404, got %v", err)
	}
}

func TestGroup_DefaultUnmatched(t *testing.T) {
	sg := sentinel.NewGroup().
		On(errNotFound, sentinel.NotFound("NOT_FOUND")).
		Default(func(ctx context.Context, err error) error {
			return kerrors.InternalServer("INTERNAL", "boom")
		})
	h := sg.Middleware()(func(ctx context.Context, req any) (any, error) {
		return nil, errUnknown
	})
	_, err := h(context.Background(), nil)
	ke := kerrors.FromError(err)
	if ke == nil || ke.Code != 500 {
		t.Fatalf("expected 500, got %v", err)
	}
}

// The default fallback keeps the message generic but carries the original error as the cause, for the request log.
func TestGroup_DefaultFallbackKeepsCause(t *testing.T) {
	h := sentinel.NewGroup().Middleware()(func(ctx context.Context, req any) (any, error) {
		return nil, fmt.Errorf("query sys_user: %w", errUnknown)
	})
	_, err := h(context.Background(), nil)
	ke := kerrors.FromError(err)
	if ke.Code != 500 || ke.Message != "internal error" || !errors.Is(ke.Unwrap(), errUnknown) {
		t.Fatalf("expected 500 internal error caused by errUnknown, got %v", err)
	}
}

func TestGroup_NoErrorPassesThrough(t *testing.T) {
	sg := sentinel.NewGroup()
	h := sg.Middleware()(func(ctx context.Context, req any) (any, error) {
		return "ok", nil
	})
	resp, err := h(context.Background(), nil)
	if err != nil || resp != "ok" {
		t.Fatalf("expected ok/nil, got %v/%v", resp, err)
	}
}

// A wrapped sentinel still matches via errors.Is, but the outgoing Message must be the sentinel's own sentence:
// the context the caller added (here the table name) is for developers and must not reach the message users read.
func TestConvenience_WrappedSentinelKeepsSentinelMessage(t *testing.T) {
	sg := sentinel.NewGroup().On(errNotFound, sentinel.NotFound("NOT_FOUND"))
	h := sg.Middleware()(func(ctx context.Context, req any) (any, error) {
		return nil, fmt.Errorf("query internal_account: %w", errNotFound)
	})
	_, err := h(context.Background(), nil)
	ke := kerrors.FromError(err)
	if ke.Message != "record not found" {
		t.Fatalf("message = %q, want %q", ke.Message, "record not found")
	}
	if strings.Contains(ke.Message, "internal_account") {
		t.Fatalf("internal detail leaked into message: %q", ke.Message)
	}
}

// 412 is the outgoing wire shape: users map it to and from gRPC FAILED_PRECONDITION, so changing the code breaks the contract.
func TestPreconditionFailed_Maps412(t *testing.T) {
	errInUse := errors.New("category in use")
	sg := sentinel.NewGroup().On(errInUse, sentinel.PreconditionFailed("CATEGORY_IN_USE"))
	h := sg.Middleware()(func(ctx context.Context, req any) (any, error) {
		return nil, fmt.Errorf("delete category: %w", errInUse)
	})
	_, err := h(context.Background(), nil)
	ke := kerrors.FromError(err)
	if ke.Code != 412 || ke.Reason != "CATEGORY_IN_USE" || ke.Message != "category in use" {
		t.Fatalf("got code=%d reason=%q message=%q", ke.Code, ke.Reason, ke.Message)
	}
}

// A registration that could never run is recorded and returned by Err, so it fails startup instead of being dropped.
func TestGroup_InvalidRegistrationRecordsError(t *testing.T) {
	cases := map[string]func(*sentinel.Group){
		"On nil sentinel":       func(g *sentinel.Group) { g.On(nil, sentinel.NotFound("NOTE_NOT_FOUND")) },
		"On nil handler":        func(g *sentinel.Group) { g.On(errNotFound, nil) },
		"OnMessage nil message": func(g *sentinel.Group) { g.OnMessage(errNotFound, nil, buildNotFound) },
		"OnMessage nil build":   func(g *sentinel.Group) { g.OnMessage(errNotFound, &i18n.Message{ID: "X", Other: "x"}, nil) },
		"Default nil handler":   func(g *sentinel.Group) { g.Default(nil) },
	}
	for name, register := range cases {
		t.Run(name, func(t *testing.T) {
			g := sentinel.NewGroup()
			register(g)
			if err := g.Err(); err == nil || !strings.Contains(err.Error(), "keel/sentinel.rule-invalid:") {
				t.Fatalf("Err() = %v, want rule sentinel.rule-invalid", err)
			}
		})
	}
	if err := sentinel.NewGroup().On(errNotFound, sentinel.NotFound("NOTE_NOT_FOUND")).Err(); err != nil {
		t.Fatalf("valid registration: Err() = %v, want nil", err)
	}
}

// Cancellation and deadlines map the same whether they arrive as context errors or as the gRPC status a stream returns
// when its client goes away; otherwise a client closing a health Watch shows up as a 500 with an ERROR log.
func TestGroup_CanceledAndDeadline(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code int32
	}{
		{context.Canceled, 499},
		{status.Error(codes.Canceled, "Stream has ended."), 499},
		{context.DeadlineExceeded, 504},
		{status.Error(codes.DeadlineExceeded, "deadline"), 504},
	} {
		h := sentinel.NewGroup().Middleware()(func(ctx context.Context, req any) (any, error) {
			return nil, tc.err
		})
		_, err := h(context.Background(), nil)
		if ke := kerrors.FromError(err); ke == nil || ke.Code != tc.code {
			t.Errorf("%v: got %v, want code %d", tc.err, err, tc.code)
		}
	}
}
