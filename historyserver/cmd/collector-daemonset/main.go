// Command collector-daemonset is a PoC for kuberay#5606: a node-level
// DaemonSet that replaces the per-Pod History Server collector sidecar.
//
// It watches Ray Pods scheduled on its node and, for each one, runs an
// unmodified `collector` child process whose identity (cluster, namespace,
// role, owner, Pod IP) and Ray temp dir are passed through env vars, exactly
// as the sidecar would receive them. It also serves the node-wide Ray events
// endpoint on a hostPort and routes each request to the right child by the
// sender's Pod IP, since Ray events carry no cluster identity of their own.
//
// This is a throwaway proof of concept, not production code.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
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
)

const (
	labelCluster       = "ray.io/cluster"
	labelNodeType      = "ray.io/node-type"
	labelOriginatedCRD = "ray.io/originated-from-crd"
	labelOriginatedCR  = "ray.io/originated-from-cr-name"

	modeHostPath = "hostpath"
	modeEmptyDir = "emptydir"

	stopOnContainersExited = "containers-exited"
	stopOnTerminating      = "terminating"
)

type config struct {
	nodeName        string
	mode            string
	hostPathRoot    string // mode A: per-Pod dirs at <root>/<ns>_<pod>
	kubeletPodsRoot string // mode B: kubelet's pods dir as mounted in this container
	emptyDirName    string // mode B: name of the Ray Pods' /tmp/ray emptyDir volume
	stateRoot       string // per-Pod event buffers, on hostPath so they survive DS restarts
	collectorBin    string
	eventsPort      int
	childPortBase   int
	dashboardPort   int
	stopOn          string // containers-exited | terminating
}

type child struct {
	pod      *corev1.Pod
	tmpRoot  string
	port     int
	cancel   context.CancelFunc
	done     chan struct{}
	stopping bool
	podGone  bool // set when stopped because the Pod went away (not on DS shutdown)
}

type supervisor struct {
	cfg      config
	mu       sync.Mutex
	children map[string]*child // key: pod UID
	byIP     map[string]*child // key: pod IP (only for non-hostNetwork pods)
	nextPort int
	wg       sync.WaitGroup
}

func main() {
	var cfg config
	flag.StringVar(&cfg.mode, "mode", envOr("LOG_ACCESS_MODE", modeHostPath), "how Ray logs are reached: hostpath | emptydir")
	flag.StringVar(&cfg.hostPathRoot, "hostpath-root", envOr("HOSTPATH_ROOT", "/var/lib/ray-collector/pods"), "")
	flag.StringVar(&cfg.kubeletPodsRoot, "kubelet-pods-root", envOr("KUBELET_PODS_ROOT", "/host/kubelet/pods"), "")
	flag.StringVar(&cfg.emptyDirName, "emptydir-name", envOr("RAY_LOGS_VOLUME_NAME", "ray-logs"), "")
	flag.StringVar(&cfg.stateRoot, "state-root", envOr("STATE_ROOT", "/var/lib/ray-collector/state"), "")
	flag.StringVar(&cfg.collectorBin, "collector-bin", envOr("COLLECTOR_BIN", "/usr/local/bin/collector"), "")
	flag.IntVar(&cfg.eventsPort, "events-port", 8084, "node-wide Ray events port (exposed as hostPort)")
	flag.IntVar(&cfg.childPortBase, "child-port-base", 20000, "first loopback port for per-Pod children")
	flag.IntVar(&cfg.dashboardPort, "dashboard-port", 8265, "")
	flag.StringVar(&cfg.stopOn, "stop-on", os.Getenv("STOP_ON"), "when to stop a Pod's collector: containers-exited | terminating (default: per mode)")
	flag.Parse()
	cfg.nodeName = os.Getenv("NODE_NAME")
	if cfg.nodeName == "" {
		logrus.Fatal("NODE_NAME must be set (downward API spec.nodeName)")
	}
	if cfg.mode != modeHostPath && cfg.mode != modeEmptyDir {
		logrus.Fatalf("unknown mode %q", cfg.mode)
	}
	stopOn, warning, err := resolveStopOn(cfg.mode, cfg.stopOn)
	if err != nil {
		logrus.Fatal(err)
	}
	if warning != "" {
		logrus.Warn(warning)
	}
	cfg.stopOn = stopOn
	logrus.Infof("collector-daemonset starting: %+v", cfg)

	restCfg, err := rest.InClusterConfig()
	if err != nil {
		logrus.Fatalf("in-cluster config: %v", err)
	}
	client := kubernetes.NewForConfigOrDie(restCfg)

	s := &supervisor{
		cfg:      cfg,
		children: map[string]*child{},
		byIP:     map[string]*child{},
		nextPort: cfg.childPortBase,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.eventsPort),
		Handler:           s.eventsHandler(),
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
		AddFunc:    func(obj any) { s.onPod(obj.(*corev1.Pod)) },
		UpdateFunc: func(_, obj any) { s.onPod(obj.(*corev1.Pod)) },
		DeleteFunc: func(obj any) {
			if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tomb.Obj
			}
			if p, ok := obj.(*corev1.Pod); ok {
				s.stopChild(string(p.UID), "pod deleted")
			}
		},
	})
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())
	logrus.Info("pod informer synced")

	<-ctx.Done()
	logrus.Info("shutdown signal received: stopping all children")
	// Stop accepting new events first so Ray's aggregator retries elsewhere/later,
	// then let each child drain and do its own final flush.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(shutdownCtx)
	cancel()
	s.mu.Lock()
	for uid := range s.children {
		s.stopChildLocked(uid, "daemonset shutdown")
	}
	s.mu.Unlock()
	s.wg.Wait()
	logrus.Info("all children exited")
}

// resolveStopOn picks when a Pod's collector does its final flush.
//
// containers-exited waits until every Ray container has exited, so it also
// gets the log lines and events Ray writes while shutting down. That only works
// with hostpath: the files outlive the Pod. With emptydir the kubelet removes
// the volume as soon as the containers have exited, so waiting means the final
// flush likely finds nothing. emptydir therefore defaults to terminating, which
// flushes when the Pod gets a deletionTimestamp, the same moment a sidecar gets
// SIGTERM. Unlike a sidecar, it does not keep the Pod (and its emptyDir) alive
// while it flushes, so it is still racing the kubelet.
//
// An empty stopOn means the per-mode default. An explicit value is honored,
// with a warning for the emptydir + containers-exited combination. An unknown
// value is an error instead of silently meaning containers-exited.
func resolveStopOn(mode, stopOn string) (resolved, warning string, err error) {
	switch stopOn {
	case "":
		if mode == modeEmptyDir {
			return stopOnTerminating, "", nil
		}
		return stopOnContainersExited, "", nil
	case stopOnTerminating:
		return stopOn, "", nil
	case stopOnContainersExited:
		if mode == modeEmptyDir {
			return stopOn, "stop-on=containers-exited with mode=emptydir: the kubelet removes the emptyDir once the containers exit, so the final flush will likely find no files", nil
		}
		return stopOn, "", nil
	default:
		return "", "", fmt.Errorf("unknown stop-on %q: want %q or %q", stopOn, stopOnContainersExited, stopOnTerminating)
	}
}

// onPod reconciles a single Ray Pod: start a child when it is running with an
// IP and its log dir is reachable, and stop it when the Pod goes away. When it
// stops depends on stopOn; see resolveStopOn.
func (s *supervisor) onPod(p *corev1.Pod) {
	uid := string(p.UID)
	done := p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
	if p.DeletionTimestamp != nil || done {
		if s.cfg.stopOn == stopOnTerminating || done || allContainersExited(p) {
			s.stopChild(uid, "pod terminating (containers exited or stopOn=terminating)")
		}
		return
	}
	if p.Status.Phase != corev1.PodRunning || p.Status.PodIP == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.children[uid]; ok {
		return
	}
	tmpRoot, err := s.tmpRootFor(p)
	if err != nil {
		logrus.Warnf("[%s/%s] log dir not ready yet: %v", p.Namespace, p.Name, err)
		return
	}
	c := &child{pod: p.DeepCopy(), tmpRoot: tmpRoot, port: s.nextPort, done: make(chan struct{})}
	s.nextPort++
	// cancel is kept on the child and called from stopChildLocked.
	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // G118: cancel stored in c.cancel.
	c.cancel = cancel
	s.children[uid] = c
	if p.Spec.HostNetwork {
		// Source-IP routing cannot tell hostNetwork Pods apart (they share the
		// node IP), so events from them are not routed. Logs still work.
		logrus.Warnf("[%s/%s] hostNetwork pod: events cannot be attributed by source IP", p.Namespace, p.Name)
	} else {
		s.byIP[p.Status.PodIP] = c
	}
	s.wg.Add(1)
	go s.runChild(ctx, c)
}

func (s *supervisor) tmpRootFor(p *corev1.Pod) (string, error) {
	var dir string
	switch s.cfg.mode {
	case modeHostPath:
		dir = filepath.Join(s.cfg.hostPathRoot, p.Namespace+"_"+p.Name)
	case modeEmptyDir:
		dir = filepath.Join(s.cfg.kubeletPodsRoot, string(p.UID), "volumes", "kubernetes.io~empty-dir", s.cfg.emptyDirName)
	}
	if _, err := os.Stat(dir); err != nil {
		return "", err
	}
	return dir, nil
}

// runChild runs the collector for one Pod, restarting it with backoff if it
// exits while the Pod is still alive (e.g. node ID lookup timed out at startup).
func (s *supervisor) runChild(ctx context.Context, c *child) {
	defer s.wg.Done()
	defer close(c.done)
	p := c.pod
	tag := p.Namespace + "/" + p.Name
	backoff := 5 * time.Second
	for {
		start := time.Now()
		err := s.execChild(ctx, c, tag)
		if ctx.Err() != nil {
			logrus.Infof("[%s] child exited after stop: %v", tag, err)
			break
		}
		logrus.Warnf("[%s] child exited unexpectedly after %s: %v; restarting in %s", tag, time.Since(start).Round(time.Second), err, backoff)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
			continue
		}
		break
	}
	s.mu.Lock()
	podGone := c.podGone
	s.mu.Unlock()
	// Only reclaim the hostPath dir once the Pod is gone and its final flush is
	// done. On a DaemonSet restart the Ray Pod is still running and this dir IS
	// its live /tmp/ray: removing it kills Ray (observed in the PoC).
	if s.cfg.mode == modeHostPath && podGone {
		if err := os.RemoveAll(c.tmpRoot); err != nil {
			logrus.Warnf("[%s] failed to remove %s: %v", tag, c.tmpRoot, err)
		} else {
			logrus.Infof("[%s] removed %s", tag, c.tmpRoot)
		}
	}
	s.mu.Lock()
	delete(s.children, string(p.UID))
	if s.byIP[p.Status.PodIP] == c {
		delete(s.byIP, p.Status.PodIP)
	}
	s.mu.Unlock()
}

func (s *supervisor) execChild(ctx context.Context, c *child, tag string) error {
	p := c.pod
	cluster := p.Labels[labelCluster]
	role := "Worker"
	if strings.EqualFold(p.Labels[labelNodeType], "head") {
		role = "Head"
	}
	env := append(os.Environ(), // passes STORAGE_BACKEND, S3_*, RAY_COLLECTOR_* through
		"RAY_TMP_ROOT="+c.tmpRoot,
		"RAY_COLLECTOR_EVENT_DATA_DIR="+filepath.Join(s.cfg.stateRoot, string(p.UID), "event-data"),
		fmt.Sprintf("EVENTS_PORT=%d", c.port),
		"POD_IP="+p.Status.PodIP,
		"RAY_CLUSTER_NAME="+cluster,
		"RAY_CLUSTER_NAMESPACE="+p.Namespace,
		"RAY_ROLE="+role,
		fmt.Sprintf("FQ_RAY_IP=%s-head-svc.%s.svc.cluster.local", cluster, p.Namespace),
		fmt.Sprintf("RAY_DASHBOARD_PORT=%d", s.cfg.dashboardPort),
	)
	if v := p.Labels[labelOriginatedCRD]; v != "" {
		env = append(env, "OWNER_KIND="+v)
	}
	if v := p.Labels[labelOriginatedCR]; v != "" {
		env = append(env, "OWNER_NAME="+v)
	}
	if role == "Head" {
		env = append(env, fmt.Sprintf("RAY_DASHBOARD_ADDRESS=http://%s:%d", p.Status.PodIP, s.cfg.dashboardPort))
	}

	// collectorBin comes from the DaemonSet's own flags (operator-controlled), not from Pod data.
	cmd := exec.CommandContext(ctx, s.cfg.collectorBin) //nolint:gosec // G204: binary path is trusted config.
	// On ctx cancel, send the same signal the sidecar gets from the kubelet:
	// it triggers the collector's final log upload and event flush.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.Env = env
	out := prefixWriter("[" + tag + "] ")
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		return err
	}
	logrus.Infof("[%s] started collector pid=%d role=%s tmpRoot=%s eventsPort=%d", tag, cmd.Process.Pid, role, c.tmpRoot, c.port)

	return cmd.Wait()
}

// stopChild stops a Pod's collector because the Pod is going away.
func (s *supervisor) stopChild(uid, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.children[uid]; ok {
		c.podGone = true
	}
	s.stopChildLocked(uid, reason)
}

func (s *supervisor) stopChildLocked(uid, reason string) {
	c, ok := s.children[uid]
	if !ok || c.stopping {
		return
	}
	c.stopping = true
	logrus.Infof("[%s/%s] stopping child: %s", c.pod.Namespace, c.pod.Name, reason)
	c.cancel()
}

// eventsHandler is the node-wide replacement for each sidecar's
// localhost:8084/v1/events.
//
// Ray events carry no cluster identity, so the sender must be attributed:
//   - Preferred: /v1/events/<namespace>/<pod>, with the Ray Pod setting
//     RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR from downward-API env.
//     Works for hostNetwork Pods and regardless of CNI SNAT.
//   - Fallback: source Pod IP. Does NOT work through a hostPort on kind
//     (portmap SNATs pod->hostIP:hostPort traffic to the bridge IP).
func (s *supervisor) eventsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events", func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			http.Error(w, "bad remote addr", http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		c := s.byIP[host]
		s.mu.Unlock()
		s.proxyTo(w, r, c, "source "+host)
	})
	mux.HandleFunc("/v1/events/{namespace}/{pod}", func(w http.ResponseWriter, r *http.Request) {
		ns, name := r.PathValue("namespace"), r.PathValue("pod")
		s.mu.Lock()
		var c *child
		for _, cand := range s.children {
			if cand.pod.Namespace == ns && cand.pod.Name == name {
				c = cand
				break
			}
		}
		s.mu.Unlock()
		r.URL.Path = "/v1/events"
		r.URL.RawPath = ""
		s.proxyTo(w, r, c, ns+"/"+name)
	})
	return mux
}

func (s *supervisor) proxyTo(w http.ResponseWriter, r *http.Request, c *child, who string) {
	s.mu.Lock()
	var port int
	if c != nil && !c.stopping {
		port = c.port
	}
	s.mu.Unlock()
	if port == 0 {
		// Unknown sender, child not started yet, or already draining: ask
		// Ray's aggregator to retry, mirroring the sidecar's drain behavior.
		logrus.Warnf("events from unknown/draining sender %s: 503", who)
		w.Header().Set("Retry-After", "5")
		http.Error(w, "no collector for sender", http.StatusServiceUnavailable)
		return
	}
	target, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", port))
	proxy := httputil.NewSingleHostReverseProxy(target)
	// The child's events server comes up only after node ID and session
	// discovery; until then answer 503 + Retry-After like the sidecar's drain
	// path rather than the default 502.
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		logrus.Warnf("events for %s: child not reachable (%v): 503", who, err)
		w.Header().Set("Retry-After", "5")
		http.Error(w, "collector not ready", http.StatusServiceUnavailable)
	}
	proxy.ServeHTTP(w, r)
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

func prefixWriter(prefix string) io.Writer {
	pr, pw := io.Pipe()
	go func() {
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			fmt.Fprintln(os.Stdout, prefix+sc.Text())
		}
	}()
	return pw
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
