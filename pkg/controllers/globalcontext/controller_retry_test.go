package globalcontext

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	kyvernov2beta1 "github.com/kyverno/kyverno/api/kyverno/v2beta1"
	"github.com/kyverno/kyverno/pkg/engine/jmespath"
	"github.com/kyverno/kyverno/pkg/event"
	"github.com/kyverno/kyverno/pkg/globalcontext/k8sresource"
	"github.com/kyverno/kyverno/pkg/globalcontext/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/workqueue"
)

// recordingQueue captures AddAfter calls so tests can observe the controller's
// own backoff without waiting for real delays.
type recordingQueue struct {
	workqueue.TypedRateLimitingInterface[any]
	mu     sync.Mutex
	delays []time.Duration
}

func (q *recordingQueue) AddAfter(item any, d time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.delays = append(q.delays, d)
}

func (q *recordingQueue) recorded() []time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]time.Duration(nil), q.delays...)
}

type discardEvents struct{}

func (discardEvents) Add(...event.Info) {}

type stubEntry struct{ stopped atomic.Bool }

func (*stubEntry) Get(string) (any, error) { return nil, nil }
func (e *stubEntry) Stop()                 { e.stopped.Store(true) }

// notFoundLister reports every entry as deleted, like the informer lister does.
type notFoundLister struct{ *fakeGCELister }

func (notFoundLister) Get(name string) (*kyvernov2beta1.GlobalContextEntry, error) {
	return nil, apierrors.NewNotFound(kyvernov2beta1.Resource("globalcontextentries"), name)
}

func newRetryTestController(gce *kyvernov2beta1.GlobalContextEntry) (*controller, *recordingQueue, store.Store) {
	q := &recordingQueue{TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueue(
		workqueue.DefaultTypedControllerRateLimiter[any](),
	)}
	s := store.New(0)
	c := &controller{
		gceLister:    &fakeGCELister{entries: []*kyvernov2beta1.GlobalContextEntry{gce}},
		queue:        q,
		store:        s,
		eventGen:     discardEvents{},
		jp:           jmespath.New(nil),
		initFailures: map[string]int{},
	}
	c.newEntry = c.makeStoreEntry
	return c, q, s
}

func k8sResourceGCE(name string) *kyvernov2beta1.GlobalContextEntry {
	return &kyvernov2beta1.GlobalContextEntry{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kyvernov2beta1.GlobalContextEntrySpec{
			KubernetesResource: &kyvernov2beta1.KubernetesResource{
				Group: "example.io", Version: "v1alpha1", Resource: "widgets",
			},
		},
	}
}

// TestReconcile_ResourceNotYetServed_IsRetriedPastMaxRetries reproduces #15828:
// a GlobalContextEntry whose backing resource is not served yet (its CRD is
// applied after the entry, RBAC is granted later, ...) used to fail
// maxRetries times within a few seconds and then be dropped from the queue
// for good, leaving the entry unloaded until the pod restarted.
func TestReconcile_ResourceNotYetServed_IsRetriedPastMaxRetries(t *testing.T) {
	t.Parallel()
	gvr := schema.GroupVersionResource{Group: "example.io", Version: "v1alpha1", Resource: "widgets"}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(), map[schema.GroupVersionResource]string{gvr: "WidgetList"},
	)
	var served atomic.Bool
	dyn.PrependReactor("list", "widgets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if !served.Load() {
			return true, nil, apierrors.NewNotFound(gvr.GroupResource(), "")
		}
		list := &unstructured.UnstructuredList{}
		list.SetAPIVersion("example.io/v1alpha1")
		list.SetKind("WidgetList")
		list.SetResourceVersion("1")
		return true, list, nil
	})

	gce := k8sResourceGCE("late-crd")
	c, q, s := newRetryTestController(gce)
	c.newEntry = func(ctx context.Context, gce *kyvernov2beta1.GlobalContextEntry) (store.Entry, error) {
		return k8sresource.New(ctx, gce, c.eventGen, dyn, logr.Discard(), gvr, "", c.jp)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	attempts := maxRetries + 5
	for i := 0; i < attempts; i++ {
		err := c.reconcile(ctx, logr.Discard(), gce.Name, "", gce.Name)
		require.NoError(t, err, "a not-yet-served resource must not exhaust the workqueue retry budget")
		_, ok := s.Get(gce.Name)
		require.False(t, ok)
	}
	delays := q.recorded()
	require.Len(t, delays, attempts, "every failed attempt must schedule another one")
	assert.Equal(t, entryInitBaseDelay, delays[0])
	assert.Equal(t, entryInitMaxDelay, delays[len(delays)-1])

	// The CRD becomes established: the next scheduled attempt loads the entry.
	served.Store(true)
	require.NoError(t, c.reconcile(ctx, logr.Discard(), gce.Name, "", gce.Name))
	entry, ok := s.Get(gce.Name)
	require.True(t, ok, "entry must be loaded once its resource is served, without a restart")
	defer entry.Stop()
	assert.Empty(t, c.initFailures, "backoff state must be cleared after success")
}

func TestReconcile_InvalidProjection_IsNotRetriedForever(t *testing.T) {
	t.Parallel()
	gce := k8sResourceGCE("bad-projection")
	c, q, _ := newRetryTestController(gce)
	c.newEntry = func(context.Context, *kyvernov2beta1.GlobalContextEntry) (store.Entry, error) {
		return nil, errors.Join(store.ErrInvalidProjection, errors.New("boom"))
	}
	err := c.reconcile(context.Background(), logr.Discard(), gce.Name, "", gce.Name)
	assert.ErrorIs(t, err, store.ErrInvalidProjection)
	assert.Empty(t, q.recorded())
}

func TestReconcile_CancelledContext_ReturnsError(t *testing.T) {
	t.Parallel()
	gce := k8sResourceGCE("shutdown")
	c, q, _ := newRetryTestController(gce)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.newEntry = func(context.Context, *kyvernov2beta1.GlobalContextEntry) (store.Entry, error) {
		return nil, errors.New("informer stopped")
	}
	assert.Error(t, c.reconcile(ctx, logr.Discard(), gce.Name, "", gce.Name))
	assert.Empty(t, q.recorded())
}

func TestReconcile_SpecUpdateResetsBackoff(t *testing.T) {
	t.Parallel()
	gce := k8sResourceGCE("updated")
	c, q, s := newRetryTestController(gce)
	fail := true
	c.newEntry = func(context.Context, *kyvernov2beta1.GlobalContextEntry) (store.Entry, error) {
		if fail {
			return nil, errors.New("not served")
		}
		return &stubEntry{}, nil
	}
	for i := 0; i < 4; i++ {
		require.NoError(t, c.reconcile(context.Background(), logr.Discard(), gce.Name, "", gce.Name))
	}
	assert.Equal(t, 8*time.Second, q.recorded()[3])

	updated := gce.DeepCopy()
	updated.Spec.KubernetesResource.Resource = "gadgets"
	c.updateGTXEntry(gce, updated)
	require.NoError(t, c.reconcile(context.Background(), logr.Discard(), gce.Name, "", gce.Name))
	assert.Equal(t, entryInitBaseDelay, q.recorded()[4], "a spec change must restart the backoff")

	fail = false
	require.NoError(t, c.reconcile(context.Background(), logr.Discard(), gce.Name, "", gce.Name))
	_, ok := s.Get(gce.Name)
	assert.True(t, ok)
}

func TestReconcile_DeleteClearsBackoff(t *testing.T) {
	t.Parallel()
	gce := k8sResourceGCE("deleted")
	c, _, _ := newRetryTestController(gce)
	c.newEntry = func(context.Context, *kyvernov2beta1.GlobalContextEntry) (store.Entry, error) {
		return nil, errors.New("not served")
	}
	require.NoError(t, c.reconcile(context.Background(), logr.Discard(), gce.Name, "", gce.Name))
	require.Len(t, c.initFailures, 1)

	c.gceLister = notFoundLister{&fakeGCELister{}}
	require.NoError(t, c.reconcile(context.Background(), logr.Discard(), gce.Name, "", gce.Name))
	assert.Empty(t, c.initFailures)
}

func TestInitFailureDelay(t *testing.T) {
	t.Parallel()
	for failures, want := range map[int]time.Duration{
		0:    time.Second,
		1:    2 * time.Second,
		5:    32 * time.Second,
		8:    256 * time.Second,
		9:    entryInitMaxDelay,
		1000: entryInitMaxDelay,
	} {
		assert.Equal(t, want, initFailureDelay(failures), "failures=%d", failures)
	}
}
