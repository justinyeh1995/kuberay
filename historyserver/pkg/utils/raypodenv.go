package utils

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
)

// RayPodEnv holds what the collector knows about the one Ray Pod it serves:
// where that Pod's Ray temp dir is, how to reach its Ray head, and how to
// authenticate to the Dashboard.
//
// A sidecar collector fills it from its own environment with RayPodEnvFromOS.
// Keeping it in a value instead of reading the environment at each use lets one
// process serve several Ray Pods, each with its own RayPodEnv.
type RayPodEnv struct {
	// TmpRayRoot is the Ray temp dir (RAY_TMP_ROOT). Empty means /tmp/ray.
	TmpRayRoot string
	// PodIP is the Ray Pod's IP (POD_IP), used to find its Ray node ID.
	PodIP string
	// RayHeadAddr is the Ray head's address (FQ_RAY_IP).
	RayHeadAddr string
	// DashboardPort is used when RayHeadAddr has no port (RAY_DASHBOARD_PORT).
	DashboardPort string

	// AuthMode is RAY_AUTH_MODE; "token" requires a credential.
	AuthMode string
	// K8sTokenAuth is RAY_ENABLE_K8S_TOKEN_AUTH.
	K8sTokenAuth bool
	// K8sTokenPath is the projected ServiceAccount token file. Empty means RayK8sTokenPath.
	K8sTokenPath string
	// AuthToken is a static token (RAY_AUTH_TOKEN).
	AuthToken string
}

// RayPodEnvFromOS reads a RayPodEnv from the process environment, the way a
// sidecar collector sees its Ray Pod.
func RayPodEnvFromOS() *RayPodEnv {
	k8sTokenAuth, err := strconv.ParseBool(os.Getenv(RAY_ENABLE_K8S_TOKEN_AUTH_ENV_VAR))
	return &RayPodEnv{
		TmpRayRoot:    os.Getenv("RAY_TMP_ROOT"),
		PodIP:         os.Getenv("POD_IP"),
		RayHeadAddr:   os.Getenv("FQ_RAY_IP"),
		DashboardPort: os.Getenv("RAY_DASHBOARD_PORT"),
		AuthMode:      os.Getenv(RAY_AUTH_MODE_ENV_VAR),
		K8sTokenAuth:  err == nil && k8sTokenAuth,
		AuthToken:     strings.TrimSpace(os.Getenv(RAY_AUTH_TOKEN_ENV_VAR)),
	}
}

// TmpRoot returns the Ray temp dir.
func (e *RayPodEnv) TmpRoot() string {
	if e.TmpRayRoot != "" {
		return e.TmpRayRoot
	}
	return defaultTmpRayRoot
}

// SessionLatestPath returns the session_latest symlink under the Ray temp dir.
func (e *RayPodEnv) SessionLatestPath() string {
	return filepath.Join(e.TmpRoot(), "session_latest")
}

// PrevLogsPath returns the prev-logs dir under the Ray temp dir.
func (e *RayPodEnv) PrevLogsPath() string {
	return filepath.Join(e.TmpRoot(), "prev-logs")
}

// PersistCompletePath returns the persist-complete-logs dir under the Ray temp dir.
func (e *RayPodEnv) PersistCompletePath() string {
	return filepath.Join(e.TmpRoot(), "persist-complete-logs")
}

// ResolveSessionLatest resolves session_latest to the active session directory.
//
// Ray creates session_latest as an absolute symlink (e.g. /tmp/ray/session_X).
// When the Ray temp dir is read from another mount point, such as a node-level
// collector reading a hostPath or the kubelet's emptyDir path, that absolute
// target does not exist. The target is then rebased onto TmpRoot, since session
// directories always live next to the symlink.
func (e *RayPodEnv) ResolveSessionLatest() (string, error) {
	symlinkPath := e.SessionLatestPath()
	target, err := os.Readlink(symlinkPath)
	if err != nil {
		// Not a symlink (or missing): fall back to the generic resolver so
		// callers see the same errors as before.
		return filepath.EvalSymlinks(symlinkPath)
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(filepath.Dir(symlinkPath), target)
	}
	target = filepath.Clean(target)
	if _, statErr := os.Stat(target); statErr != nil {
		rebased := filepath.Join(e.TmpRoot(), filepath.Base(target))
		if _, err := os.Stat(rebased); err == nil {
			return rebased, nil
		}
		return "", statErr
	}
	return filepath.EvalSymlinks(target)
}

// GetSessionDir waits for session_latest to point to an active session and
// returns that session's directory.
func (e *RayPodEnv) GetSessionDir() (string, error) {
	var lastErr error
	for range 12 {
		symlinkPath := e.SessionLatestPath()
		resolvedPath, resolveErr := e.ResolveSessionLatest()

		if resolveErr == nil {
			if IsSessionDirActive(resolvedPath) {
				return resolvedPath, nil
			}
			logrus.Infof("Session directory resolved to %s, but it is not active (raylet socket not ready). Retrying...", resolvedPath)
		} else {
			if !os.IsNotExist(resolveErr) {
				return "", fmt.Errorf("failed to resolve session_latest symlink %s: %w", symlinkPath, resolveErr)
			}
			lastErr = resolveErr
			logrus.Warnf("Failed to read/resolve session_latest symlink: %v. Retrying...", resolveErr)
		}

		time.Sleep(time.Second * 5)
	}
	return "", fmt.Errorf("timeout waiting for active Ray session: %w", lastErr)
}

// MoveSessionLogsToPrevLogs moves the logs/ folder of the specified sessionDir to prev-logs.
func (e *RayPodEnv) MoveSessionLogsToPrevLogs(sessionDir, nodeID string) error {
	if nodeID == "" {
		return fmt.Errorf("nodeID cannot be empty")
	}
	sessionName := filepath.Base(sessionDir)

	oldLogsDir := filepath.Join(sessionDir, "logs")
	if !pathExists(oldLogsDir) {
		// No logs directory, nothing to move
		return nil
	}

	dest := filepath.Join(e.PrevLogsPath(), sessionName, nodeID)
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return fmt.Errorf("failed to create destination path %s: %w", dest, err)
	}

	destLogsDir := filepath.Join(dest, "logs")
	if err := os.Rename(oldLogsDir, destLogsDir); err != nil {
		return fmt.Errorf("failed to move logs from %s to %s: %w", oldLogsDir, destLogsDir, err)
	}
	logrus.Infof("Moved session logs from %s to %s", oldLogsDir, destLogsDir)
	return nil
}

// MoveLeftoverSessionLogs scans the Ray temp dir for any old session_* directories (dirPath != activeSessionDir)
// and moves their logs/ folder to prev-logs/<sessionName>/<nodeID>/logs for final upload and cleanup.
//
// Parity with Boilerplate Command:
// This function replaces the exact shell check and move previously required in Ray container `command:` override:
//
//	[ -d "$RAY_TMP_ROOT/session_latest" ] && mv "$RAY_TMP_ROOT/session_latest/logs" "$dest/logs"
//
// Both the old command and this Go code move the previous session's logs out of the way before overwrite,
// allowing logcollector to upload them to storage (GCS/S3) and clean up the temporary directory.
func (e *RayPodEnv) MoveLeftoverSessionLogs(activeSessionDir, nodeID string) error {
	if activeSessionDir == "" || nodeID == "" {
		return fmt.Errorf("activeSessionDir and nodeID cannot be empty")
	}
	activeSessionName := filepath.Base(activeSessionDir)
	root := e.TmpRoot()
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("failed to read Ray temporary root directory %s: %w", root, err)
	}
	var moveErrs []string
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "session_") {
			continue
		}
		if entry.Name() == activeSessionName || entry.Name() == "session_latest" {
			continue
		}
		dirPath := filepath.Join(root, entry.Name())
		if err := e.MoveSessionLogsToPrevLogs(dirPath, nodeID); err != nil {
			logrus.Warnf("Failed to relocate leftover session logs for %s: %v", dirPath, err)
			moveErrs = append(moveErrs, fmt.Sprintf("%s: %v", dirPath, err))
		}
	}
	if len(moveErrs) > 0 {
		return fmt.Errorf("failed to relocate some session logs: %s", strings.Join(moveErrs, "; "))
	}
	return nil
}

// FetchCurrentNodeID performs a single non-blocking query to discover the active Ray NodeID for the Pod IP.
func (e *RayPodEnv) FetchCurrentNodeID() (string, error) {
	podIP := e.PodIP
	if podIP == "" {
		return "", ErrPodIPNotSet
	}
	rayheadAddr := e.RayHeadAddr
	if rayheadAddr == "" {
		return "", ErrFQRayIPNotSet
	}
	addr := rayheadAddr
	scheme := "http://"
	if after, ok := strings.CutPrefix(addr, "https://"); ok {
		scheme, addr = "https://", after
	}
	addr = strings.TrimPrefix(addr, "http://")
	if !strings.Contains(addr, ":") {
		port := e.DashboardPort
		if port == "" {
			port = "8265"
		}
		addr += ":" + port
	}
	endpoint := fmt.Sprintf("%s%s/api/v0/nodes?limit=10000", scheme, strings.TrimRight(addr, "/"))
	client := &http.Client{Timeout: 1 * time.Second}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	if err := e.SetRayAuthHeader(req); err != nil {
		return "", fmt.Errorf("failed to authenticate request to %s: %w", endpoint, err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if IsAuthFailure(resp.StatusCode) {
		return "", fmt.Errorf("%w: HTTP status %d from endpoint %s", errDashboardAuthFailed, resp.StatusCode, endpoint)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP status %d from endpoint %s", resp.StatusCode, endpoint)
	}

	var payload nodeSummaryResp
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", err
	}
	for _, node := range payload.Data.Result.Result {
		if node.NodeIP == podIP && node.NodeID != "" && node.State == "ALIVE" {
			return node.NodeID, nil
		}
	}
	return "", fmt.Errorf("no ALIVE Ray node found for Pod IP %s", podIP)
}

// GetNodeRayIDWithFQIP retries FetchCurrentNodeID until the Ray head is ready.
func (e *RayPodEnv) GetNodeRayIDWithFQIP() (string, error) {
	var lastErr error
	// Retry loop waiting for Ray Head to become ready. 12 times so the total timeout is 60 seconds
	for i := range 12 {
		nodeID, err := e.FetchCurrentNodeID()
		if err == nil {
			return nodeID, nil
		}
		if errors.Is(err, ErrPodIPNotSet) || errors.Is(err, ErrFQRayIPNotSet) ||
			errors.Is(err, errDashboardAuthFailed) || errors.Is(err, errRayAuthConfig) {
			return "", err
		}
		logrus.Warnf("Attempt %d/12 to discover Ray NodeID failed: %v, retrying in 5s", i+1, err)
		lastErr = err
		time.Sleep(5 * time.Second)
	}
	return "", fmt.Errorf("timeout: failed to discover Ray NodeID via HTTP endpoint for Pod IP %s: %w", e.PodIP, lastErr)
}

func (e *RayPodEnv) rayAuthToken() (string, error) {
	switch {
	case e.K8sTokenAuth:
		tokenPath := e.K8sTokenPath
		if tokenPath == "" {
			tokenPath = RayK8sTokenPath
		}
		raw, err := os.ReadFile(tokenPath)
		if err != nil {
			return "", fmt.Errorf("%w: failed to read projected ServiceAccount token at %s: %w", errRayAuthConfig, tokenPath, err)
		}
		token := strings.TrimSpace(string(raw))
		if token == "" {
			return "", fmt.Errorf("%w: projected ServiceAccount token at %s is empty", errRayAuthConfig, tokenPath)
		}
		return token, nil
	case e.AuthToken != "":
		return e.AuthToken, nil
	case strings.EqualFold(e.AuthMode, RayAuthModeToken):
		return "", fmt.Errorf("%w: %s=%s but no credential is available: set %s, or %s=true with the projected token volume mounted at %s",
			errRayAuthConfig, RAY_AUTH_MODE_ENV_VAR, RayAuthModeToken, RAY_AUTH_TOKEN_ENV_VAR, RAY_ENABLE_K8S_TOKEN_AUTH_ENV_VAR, RayTokenMountPath)
	default:
		return "", nil
	}
}

// SetRayAuthHeader sets the Ray Dashboard credential on req, if one is configured.
func (e *RayPodEnv) SetRayAuthHeader(req *http.Request) error {
	token, err := e.rayAuthToken()
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set(RayAuthHeader, "Bearer "+token)
	}
	return nil
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}
