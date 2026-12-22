package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func testPod(ns, name, uid string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)}}
}

func TestEventsHandler_RoutesByPath(t *testing.T) {
	m := newManager(config{}, nil)
	got := map[string]string{}
	for _, name := range []string{"head-a", "head-b"} {
		pc := newPodCollector(testPod("ns", name, "uid-"+name), "", config{}, nil)
		pc.events = http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			got[name] = r.URL.Path
		})
		m.pods["uid-"+name] = pc
	}
	h := m.eventsHandler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/ns/head-b", strings.NewReader("[]")))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, map[string]string{"head-b": "/v1/events"}, got)

	// Unknown sender, the same Pod name in another namespace, and a known Pod
	// whose collectors are not ready yet.
	m.pods["uid-c"] = newPodCollector(testPod("other", "head-c", "uid-c"), "", config{}, nil)
	for _, p := range []string{"/v1/events/ns/nobody", "/v1/events/other/head-b", "/v1/events/other/head-c"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, p, strings.NewReader("[]")))
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, p)
		assert.Equal(t, "5", rec.Header().Get("Retry-After"), p)
	}
}

func TestPodCollector_StopIsIdempotent(t *testing.T) {
	pc := newPodCollector(testPod("ns", "p", "u"), "", config{}, nil)
	pc.stop(false, "daemonset shutdown")
	pc.stop(true, "pod deleted")
	assert.True(t, pc.podGone())
	select {
	case <-pc.stopCh:
	default:
		t.Fatal("stopCh not closed")
	}
}

func TestAllContainersExited(t *testing.T) {
	running := corev1.ContainerStatus{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}
	exited := corev1.ContainerStatus{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}}
	p := &corev1.Pod{}
	assert.True(t, allContainersExited(p))
	p.Status.ContainerStatuses = []corev1.ContainerStatus{exited, running}
	assert.False(t, allContainersExited(p))
	p.Status.ContainerStatuses = []corev1.ContainerStatus{exited, exited}
	assert.True(t, allContainersExited(p))
}

func TestSettingsFromEnv(t *testing.T) {
	t.Setenv("STORAGE_ROOT_DIR", "root")
	t.Setenv("RAY_COLLECTOR_LOG_UPLOAD_INTERVAL", "30s")
	t.Setenv("RAY_COLLECTOR_EVENT_MAX_DISK_MB", "10")
	t.Setenv("RAY_COLLECTOR_ADDITIONAL_ENDPOINTS", " /a, ,/b ")
	s, err := settingsFromEnv()
	require.NoError(t, err)
	assert.Equal(t, "root", s.storageRootDir)
	assert.Equal(t, 30*time.Second, s.logUploadInterval)
	assert.Equal(t, time.Minute, s.pushInterval)
	assert.Equal(t, int64(10*1024*1024), s.event.MaxDiskBytes)
	assert.Equal(t, []string{"/a", "/b"}, s.additionalEndpoints)

	t.Setenv("PUSH_INTERVAL", "soon")
	_, err = settingsFromEnv()
	require.Error(t, err)
}
