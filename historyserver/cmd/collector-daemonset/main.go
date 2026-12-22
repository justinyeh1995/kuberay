// Command collector-daemonset is a spike for kuberay#5606: a node-level
// DaemonSet that replaces the per-Pod History Server collector sidecar.
//
// Option 1 (hostPath): each Ray Pod mounts /tmp/ray from a per-Pod hostPath
// directory, <hostpath-root>/<namespace>_<pod>, which this DaemonSet also
// mounts. The directory outlives the Pod, so the final upload can wait until
// every Ray container has exited.
//
// It watches Ray Pods on its node and runs, in this one process, a log
// collector and an event collector for each Pod. Ray Pods send events to
// http://<hostIP>:8084/v1/events/<namespace>/<pod>, and the path picks the
// Pod's event collector. All Pods share one storage writer.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/ray-project/kuberay/historyserver/pkg/collector"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
)

const labelNodeType = "ray.io/node-type"

func main() {
	var cfg config
	flag.StringVar(&cfg.hostPathRoot, "hostpath-root", envOr("HOSTPATH_ROOT", "/var/lib/ray-collector/pods"), "dir holding each Ray Pod's /tmp/ray as <namespace>_<pod>")
	flag.StringVar(&cfg.stateRoot, "state-root", envOr("STATE_ROOT", "/var/lib/ray-collector/state"), "per-Pod event buffers, on hostPath so they survive restarts")
	flag.IntVar(&cfg.eventsPort, "events-port", 8084, "node-wide Ray events port (exposed as hostPort)")
	flag.IntVar(&cfg.dashboardPort, "dashboard-port", 8265, "")
	flag.Parse()
	cfg.nodeName = os.Getenv("NODE_NAME")
	if cfg.nodeName == "" {
		logrus.Fatal("NODE_NAME must be set (downward API spec.nodeName)")
	}
	settings, err := settingsFromEnv()
	if err != nil {
		logrus.Fatal(err)
	}
	cfg.settings = settings
	logrus.Infof("collector-daemonset starting: %+v", cfg)

	writer, err := newWriter(settings.storageRootDir)
	if err != nil {
		logrus.Fatal(err)
	}

	restCfg, err := rest.InClusterConfig()
	if err != nil {
		logrus.Fatalf("in-cluster config: %v", err)
	}
	client := kubernetes.NewForConfigOrDie(restCfg)

	m := newManager(cfg, writer)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.eventsPort),
		Handler:           m.eventsHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logrus.Fatalf("events server: %v", err)
		}
	}()

	factory := informers.NewSharedInformerFactoryWithOptions(client, 0,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", cfg.nodeName).String()
			o.LabelSelector = labelNodeType
		}))
	podInformer := factory.Core().V1().Pods().Informer()
	_, _ = podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { m.onPod(obj.(*corev1.Pod)) },
		UpdateFunc: func(_, obj any) { m.onPod(obj.(*corev1.Pod)) },
		DeleteFunc: func(obj any) {
			if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tomb.Obj
			}
			if p, ok := obj.(*corev1.Pod); ok {
				m.stop(string(p.UID), true, "pod deleted")
			}
		},
	})
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())
	logrus.Info("pod informer synced")

	<-ctx.Done()
	logrus.Info("shutdown signal received: draining every Pod's collectors")
	// Each event collector answers 503 + Retry-After while it drains, like the
	// sidecar; the server closes only after every Pod is drained.
	m.stopAll()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(shutdownCtx)
	cancel()
	logrus.Info("all Pods drained")
}

type config struct {
	nodeName      string
	hostPathRoot  string
	stateRoot     string
	eventsPort    int
	dashboardPort int
	settings      settings
}

// newWriter builds the one storage writer every Pod's collectors share. The
// writers keep no per-cluster state, so a node-level config is enough.
func newWriter(storageRootDir string) (storage.StorageWriter, error) {
	backend := strings.ToLower(os.Getenv("STORAGE_BACKEND"))
	factory, ok := collector.GetWriterRegistry()[backend]
	if !ok {
		return nil, fmt.Errorf("unsupported storage backend %q", backend)
	}
	jsonData := map[string]any{}
	if p := os.Getenv("STORAGE_BACKEND_CONFIG_PATH"); p != "" {
		data, err := os.ReadFile(p) //nolint:gosec // G703: path comes from the DaemonSet's own env, as in cmd/collector.
		if err != nil {
			return nil, fmt.Errorf("read storage backend config %s: %w", p, err)
		}
		if err := json.Unmarshal(data, &jsonData); err != nil {
			return nil, fmt.Errorf("parse storage backend config %s: %w", p, err)
		}
	}
	return factory(nodeCollectorConfig(storageRootDir), jsonData)
}

// manager runs one podCollector per Ray Pod on the node.
type manager struct {
	cfg    config
	writer storage.StorageWriter

	mu   sync.Mutex
	pods map[string]*podCollector // key: Pod UID
	wg   sync.WaitGroup
}

func newManager(cfg config, writer storage.StorageWriter) *manager {
	return &manager{cfg: cfg, writer: writer, pods: map[string]*podCollector{}}
}

// onPod starts a Pod's collectors once it runs with an IP and its hostPath
// dir exists, and stops them once every Ray container has exited. The hostPath
// dir outlives the Pod, so waiting also collects what Ray writes while it
// shuts down.
func (m *manager) onPod(p *corev1.Pod) {
	uid := string(p.UID)
	finished := p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
	if p.DeletionTimestamp != nil || finished {
		if finished || allContainersExited(p) {
			m.stop(uid, true, "ray containers exited")
		}
		return
	}
	if p.Status.Phase != corev1.PodRunning || p.Status.PodIP == "" {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.pods[uid]; ok {
		return
	}
	tmpRoot := m.tmpRootFor(p)
	if _, err := os.Stat(tmpRoot); err != nil {
		logrus.Warnf("[%s/%s] hostPath dir not ready yet: %v", p.Namespace, p.Name, err)
		return
	}
	pc := newPodCollector(p.DeepCopy(), tmpRoot, m.cfg, m.writer)
	m.pods[uid] = pc
	m.wg.Go(func() {
		pc.run()
		if pc.podGone() {
			// Reclaim the dir only once the Pod is gone and its final upload is
			// done. On a DaemonSet restart the Ray Pod still runs and this dir is
			// its live /tmp/ray.
			if err := os.RemoveAll(tmpRoot); err != nil {
				logrus.Warnf("[%s] failed to remove %s: %v", pc.tag, tmpRoot, err)
			}
		}
		m.mu.Lock()
		delete(m.pods, uid)
		m.mu.Unlock()
	})
}

func (m *manager) tmpRootFor(p *corev1.Pod) string {
	return filepath.Join(m.cfg.hostPathRoot, p.Namespace+"_"+p.Name)
}

// stop stops a Pod's collectors. podGone is true when the Pod itself is going
// away, false when only this DaemonSet is.
func (m *manager) stop(uid string, podGone bool, reason string) {
	m.mu.Lock()
	pc, ok := m.pods[uid]
	m.mu.Unlock()
	if ok {
		pc.stop(podGone, reason)
	}
}

func (m *manager) stopAll() {
	m.mu.Lock()
	for _, pc := range m.pods {
		pc.stop(false, "daemonset shutdown")
	}
	m.mu.Unlock()
	m.wg.Wait()
}

// eventsHandler is the node-wide replacement for each sidecar's
// localhost:8084/v1/events. Ray events carry no cluster identity, so the Ray
// Pod names itself in the path, from downward-API env.
func (m *manager) eventsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events/{namespace}/{pod}", func(w http.ResponseWriter, r *http.Request) {
		ns, name := r.PathValue("namespace"), r.PathValue("pod")
		var h http.Handler
		m.mu.Lock()
		for _, pc := range m.pods {
			if pc.pod.Namespace == ns && pc.pod.Name == name {
				h = pc.eventsHandler()
				break
			}
		}
		m.mu.Unlock()
		if h == nil {
			// Unknown sender, or its collectors are not ready yet: ask Ray's
			// aggregator to retry, as the sidecar does while it drains.
			w.Header().Set("Retry-After", "5")
			http.Error(w, "no collector ready for "+ns+"/"+name, http.StatusServiceUnavailable)
			return
		}
		r.URL.Path = "/v1/events"
		r.URL.RawPath = ""
		h.ServeHTTP(w, r)
	})
	return mux
}

// allContainersExited reports whether every container of a terminating Pod has
// stopped, i.e. Ray can no longer write logs or send events.
func allContainersExited(p *corev1.Pod) bool {
	if len(p.Status.ContainerStatuses) == 0 {
		return true
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.State.Terminated == nil {
			return false
		}
	}
	return true
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
