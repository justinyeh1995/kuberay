package main

import (
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/eventcollector"
	"github.com/ray-project/kuberay/historyserver/pkg/collector/logcollector/runtime"
	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

const (
	labelCluster       = "ray.io/cluster"
	labelOriginatedCRD = "ray.io/originated-from-crd"
	labelOriginatedCR  = "ray.io/originated-from-cr-name"

	setupRetryInterval = 10 * time.Second
)

// settings are the collector settings shared by every Pod on the node. They
// are read from the same env vars as the sidecar collector's.
type settings struct {
	storageRootDir       string
	pushInterval         time.Duration
	logBatching          int
	logUploadInterval    time.Duration
	endpointPollInterval time.Duration
	additionalEndpoints  []string
	event                eventcollector.Options
}

func settingsFromEnv() (settings, error) {
	s := settings{
		storageRootDir:       os.Getenv("STORAGE_ROOT_DIR"),
		pushInterval:         time.Minute,
		logBatching:          1000,
		logUploadInterval:    utils.DefaultLogUploadInterval,
		endpointPollInterval: 30 * time.Second,
	}
	var err error
	durations := []struct {
		env string
		dst *time.Duration
	}{
		{"PUSH_INTERVAL", &s.pushInterval},
		{"RAY_COLLECTOR_LOG_UPLOAD_INTERVAL", &s.logUploadInterval},
		{"RAY_COLLECTOR_POLL_INTERVAL", &s.endpointPollInterval},
		{"RAY_COLLECTOR_EVENT_ROTATION_INTERVAL", &s.event.RotationInterval},
	}
	for _, d := range durations {
		if v := os.Getenv(d.env); v != "" {
			if *d.dst, err = time.ParseDuration(v); err != nil {
				return s, fmt.Errorf("invalid %s=%q: %w", d.env, v, err)
			}
		}
	}
	if v := os.Getenv("LOG_BATCHING"); v != "" {
		if s.logBatching, err = strconv.Atoi(v); err != nil {
			return s, fmt.Errorf("invalid LOG_BATCHING=%q: %w", v, err)
		}
	}
	for _, mb := range []struct {
		env string
		dst *int64
	}{
		{"RAY_COLLECTOR_EVENT_MAX_FILE_SIZE_MB", &s.event.MaxFileSizeBytes},
		{"RAY_COLLECTOR_EVENT_MAX_DISK_MB", &s.event.MaxDiskBytes},
	} {
		if v := os.Getenv(mb.env); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				return s, fmt.Errorf("invalid %s=%q: %w", mb.env, v, err)
			}
			*mb.dst = int64(n) * 1024 * 1024
		}
	}
	if v := os.Getenv("RAY_COLLECTOR_EVENT_COMPRESSION_ENABLED"); v != "" {
		if s.event.CompressionEnabled, err = strconv.ParseBool(v); err != nil {
			return s, fmt.Errorf("invalid RAY_COLLECTOR_EVENT_COMPRESSION_ENABLED=%q: %w", v, err)
		}
	}
	for ep := range strings.SplitSeq(os.Getenv("RAY_COLLECTOR_ADDITIONAL_ENDPOINTS"), ",") {
		if ep = strings.TrimSpace(ep); ep != "" {
			s.additionalEndpoints = append(s.additionalEndpoints, ep)
		}
	}
	return s, nil
}

func nodeCollectorConfig(storageRootDir string) *types.RayCollectorConfig {
	return &types.RayCollectorConfig{RootDir: storageRootDir}
}

// podCollector runs the log collector and the event collector for one Ray Pod,
// as goroutines of the DaemonSet process.
type podCollector struct {
	pod     *corev1.Pod
	tag     string
	tmpRoot string
	cfg     config
	writer  storage.StorageWriter

	stopCh   chan struct{}
	stopOnce sync.Once

	mu     sync.Mutex
	gone   bool         // the Pod is going away, not only this DaemonSet
	events http.Handler // set once the event collector is running
}

func newPodCollector(p *corev1.Pod, tmpRoot string, cfg config, writer storage.StorageWriter) *podCollector {
	return &podCollector{
		pod:     p,
		tag:     p.Namespace + "/" + p.Name,
		tmpRoot: tmpRoot,
		cfg:     cfg,
		writer:  writer,
		stopCh:  make(chan struct{}),
	}
}

func (pc *podCollector) stop(podGone bool, reason string) {
	pc.mu.Lock()
	if podGone {
		pc.gone = true
	}
	pc.mu.Unlock()
	pc.stopOnce.Do(func() {
		logrus.Infof("[%s] stopping collectors: %s", pc.tag, reason)
		close(pc.stopCh)
	})
}

func (pc *podCollector) podGone() bool {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	return pc.gone
}

// eventsHandler returns the Pod's event handler, or nil until it is ready.
// While draining it still returns the handler, which answers 503 itself.
func (pc *podCollector) eventsHandler() http.Handler {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	return pc.events
}

func (pc *podCollector) rayPodEnv() *utils.RayPodEnv {
	cluster := pc.pod.Labels[labelCluster]
	return &utils.RayPodEnv{
		TmpRayRoot:    pc.tmpRoot,
		PodIP:         pc.pod.Status.PodIP,
		RayHeadAddr:   fmt.Sprintf("%s-head-svc.%s.svc.cluster.local", cluster, pc.pod.Namespace),
		DashboardPort: strconv.Itoa(pc.cfg.dashboardPort),
	}
}

// run collects from the Pod until stop is called, then does the final upload.
func (pc *podCollector) run() {
	env := pc.rayPodEnv()
	nodeID, sessionDir, ok := pc.waitForRay(env)
	if !ok {
		logrus.Infof("[%s] stopped before Ray was ready", pc.tag)
		return
	}
	if err := env.MoveLeftoverSessionLogs(sessionDir, nodeID); err != nil {
		logrus.Warnf("[%s] failed to relocate leftover session logs: %v", pc.tag, err)
	}

	p := pc.pod
	s := pc.cfg.settings
	role := "Worker"
	if strings.EqualFold(p.Labels[labelNodeType], "head") {
		role = "Head"
	}
	cluster := p.Labels[labelCluster]
	ownerKind := strings.ToLower(p.Labels[labelOriginatedCRD])
	ownerName := p.Labels[labelOriginatedCR]
	if ownerKind == utils.RayClusterKind {
		ownerKind, ownerName = "", ""
	}

	eventOpts := s.event
	eventOpts.DataDir = filepath.Join(pc.cfg.stateRoot, string(p.UID), "event-data")
	eventOpts.PodEnv = env
	ec := eventcollector.NewEventCollector(pc.writer, s.storageRootDir, sessionDir, nodeID,
		cluster, p.Namespace, path.Base(sessionDir), ownerKind, ownerName, eventOpts)
	if err := ec.Start(); err != nil {
		logrus.Errorf("[%s] event collector did not start: %v", pc.tag, err)
		return
	}
	pc.mu.Lock()
	pc.events = ec.Handler()
	pc.mu.Unlock()

	logCfg := types.RayCollectorConfig{
		RootDir:              s.storageRootDir,
		SessionDir:           sessionDir,
		RayNodeName:          nodeID,
		Role:                 role,
		RayClusterName:       cluster,
		RayClusterNamespace:  p.Namespace,
		OwnerKind:            ownerKind,
		OwnerName:            ownerName,
		PushInterval:         s.pushInterval,
		LogBatching:          s.logBatching,
		DashboardAddress:     fmt.Sprintf("http://%s:%d", p.Status.PodIP, pc.cfg.dashboardPort),
		AdditionalEndpoints:  s.additionalEndpoints,
		EndpointPollInterval: s.endpointPollInterval,
		LogUploadInterval:    s.logUploadInterval,
		PodEnv:               env,
	}
	logsDone := make(chan struct{})
	go func() {
		defer close(logsDone)
		if err := runtime.NewCollector(&logCfg, pc.writer).Run(pc.stopCh); err != nil {
			logrus.Errorf("[%s] log collector exited: %v", pc.tag, err)
		}
	}()
	logrus.Infof("[%s] collecting: role=%s node=%s session=%s", pc.tag, role, nodeID, path.Base(sessionDir))

	<-pc.stopCh
	// Event collector first: it rejects new events with 503 + Retry-After and
	// flushes what it has, while the log collector does its final upload.
	ec.Stop()
	<-logsDone
	logrus.Infof("[%s] final upload done", pc.tag)
}

// waitForRay discovers the Pod's Ray node ID and active session, retrying
// until Ray is ready or stop is called. A sidecar exits and lets the kubelet
// restart it instead; here one Pod must not take the others down.
func (pc *podCollector) waitForRay(env *utils.RayPodEnv) (nodeID, sessionDir string, ok bool) {
	for {
		var err error
		if nodeID, err = env.GetNodeRayIDWithFQIP(); err == nil {
			if nodeID, err = utils.ConvertBase64ToHex(nodeID); err == nil {
				if sessionDir, err = env.GetSessionDir(); err == nil {
					return nodeID, sessionDir, true
				}
			}
		}
		logrus.Warnf("[%s] Ray not ready: %v; retrying in %s", pc.tag, err, setupRetryInterval)
		select {
		case <-pc.stopCh:
			return "", "", false
		case <-time.After(setupRetryInterval):
		}
	}
}
