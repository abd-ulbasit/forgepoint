package domain

import (
	"context"
	"errors"
	"testing"
	"time"
)

// watchedProvider streams words for ever and closes `stopped` when its goroutine ends.
type watchedProvider struct{ stopped chan struct{} }

func (p *watchedProvider) Kind() ProviderKind { return ProviderKindOllama }
func (p *watchedProvider) Models() []string   { return nil }
func (p *watchedProvider) Chat(ctx context.Context, _ ChatRequest) (<-chan Delta, error) {
	out := make(chan Delta)
	go func() {
		defer close(p.stopped)
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case out <- Delta{Text: "tok "}:
			}
		}
	}()
	return out, nil
}

// When the sink fails, nobody reads the provider's channel any more. The provider must
// be told to stop by the use case itself: the caller's context is never cancelled here,
// so a goroutine that waits for it would wait for ever and keep the backend generating.
func TestChatCompletion_SinkErrorStopsTheProvider(t *testing.T) {
	t.Parallel()
	prov := &watchedProvider{stopped: make(chan struct{})}
	svc := newService(t, nil, BreakerTuning{}, prov)

	_, err := svc.ChatCompletion(context.Background(), "team-a", userReq("hello"),
		func(Delta) error { return errors.New("client gone") })
	if !errors.Is(err, errSinkFailed) {
		t.Fatalf("err = %v, want errSinkFailed", err)
	}
	select {
	case <-prov.stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("provider goroutine is still blocked on its channel 2s after the client left")
	}
}
