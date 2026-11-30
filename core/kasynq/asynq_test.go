package kasynq_test

import (
	"context"
	"strings"
	"testing"

	"github.com/go-keel/keel/core/kasynq"
)

type demoPayload struct {
	ID string `json:"id"`
}

var demoTask = kasynq.NewTaskType[demoPayload]("test:demo")

// fakeClient implements only Enqueuer, which is how users fake it in biz tests, without importing asynq or
// implementing Client() along the way. It also proves the strongly typed TaskType.Enqueue runs directly against it:
// if TaskType.Enqueue went back to taking a TaskClient, this would fail to compile.
type fakeClient struct {
	typeName string
	payload  []byte
	opts     int
}

func (f *fakeClient) Enqueue(_ context.Context, typeName string, payload []byte, opts ...kasynq.EnqueueOption) (*kasynq.TaskInfo, error) {
	f.typeName, f.payload, f.opts = typeName, payload, len(opts)
	return &kasynq.TaskInfo{ID: "1"}, nil
}

// TaskType.Enqueue's glue: the task name comes from the definition, the payload is JSON-encoded and Options pass
// through.
func TestTaskType_EnqueueGlue(t *testing.T) {
	fc := &fakeClient{}
	info, err := demoTask.Enqueue(context.Background(), fc, demoPayload{ID: "42"}, kasynq.MaxRetry(3), kasynq.Queue("low"))
	if err != nil {
		t.Fatal(err)
	}
	if info.ID != "1" {
		t.Errorf("info = %+v", info)
	}
	if fc.typeName != "test:demo" || string(fc.payload) != `{"id":"42"}` || fc.opts != 2 {
		t.Errorf("glue mismatch: %q %q %d", fc.typeName, fc.payload, fc.opts)
	}
}

type fakeRegistrar struct {
	fns map[string]func(ctx context.Context, payload []byte, d kasynq.DeliveryInfo) kasynq.HandlerResult
}

func (f *fakeRegistrar) HandleFunc(taskType string, fn func(ctx context.Context, payload []byte, d kasynq.DeliveryInfo) kasynq.HandlerResult) {
	f.fns[taskType] = fn
}

// The typed handler gets the decoded payload and the delivery info; a payload that does not decode, empty included,
// is Failed without calling it: it never will decode, so retrying it would only spin through MaxRetry attempts.
func TestTaskType_HandleDecodesOrFails(t *testing.T) {
	r := &fakeRegistrar{fns: map[string]func(context.Context, []byte, kasynq.DeliveryInfo) kasynq.HandlerResult{}}
	var got demoPayload
	var gotInfo kasynq.DeliveryInfo
	demoTask.Handle(r, func(_ context.Context, p demoPayload, d kasynq.DeliveryInfo) kasynq.HandlerResult {
		got, gotInfo = p, d
		return kasynq.OK()
	})

	fn := r.fns["test:demo"]
	if fn == nil {
		t.Fatal("handler not registered under task name")
	}
	info := kasynq.DeliveryInfo{RetryAttempts: 2, TaskID: "t-1"}
	if res := fn(context.Background(), []byte(`{"id":"42"}`), info); res.String() != "OK" || got.ID != "42" || gotInfo != info {
		t.Fatalf("decode ok path: result %s, payload %+v, info %+v", res, got, gotInfo)
	}
	for _, payload := range []string{`{broken`, ``} {
		got = demoPayload{}
		res := fn(context.Background(), []byte(payload), info)
		if !strings.HasPrefix(res.String(), "Failed: kasynq: decode test:demo payload") || got != (demoPayload{}) {
			t.Errorf("payload %q: result %s, handler got %+v; want Failed without calling the handler", payload, res, got)
		}
	}
}
