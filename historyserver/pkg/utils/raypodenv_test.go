package utils

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRayPodEnvFromOS(t *testing.T) {
	t.Setenv("RAY_TMP_ROOT", "/data/ray")
	t.Setenv("POD_IP", "10.0.0.7")
	t.Setenv("FQ_RAY_IP", "head.ns.svc")
	t.Setenv("RAY_DASHBOARD_PORT", "9000")
	t.Setenv(RAY_AUTH_MODE_ENV_VAR, "token")
	t.Setenv(RAY_ENABLE_K8S_TOKEN_AUTH_ENV_VAR, "true")
	t.Setenv(RAY_AUTH_TOKEN_ENV_VAR, " static ")

	assert.Equal(t, &RayPodEnv{
		TmpRayRoot:    "/data/ray",
		PodIP:         "10.0.0.7",
		RayHeadAddr:   "head.ns.svc",
		DashboardPort: "9000",
		AuthMode:      "token",
		K8sTokenAuth:  true,
		AuthToken:     "static",
	}, RayPodEnvFromOS())
}

func TestRayPodEnv_TmpRootDefault(t *testing.T) {
	env := &RayPodEnv{}
	assert.Equal(t, defaultTmpRayRoot, env.TmpRoot())
	assert.Equal(t, filepath.Join(defaultTmpRayRoot, "session_latest"), env.SessionLatestPath())
}

// Two RayPodEnvs in one process must each use their own Pod's settings, not
// the process environment.
func TestRayPodEnv_TwoPodsInOneProcess(t *testing.T) {
	t.Setenv("RAY_TMP_ROOT", "/should/not/be/used")
	t.Setenv("POD_IP", "10.9.9.9")

	nodes := `{"data":{"result":{"result":[
		{"node_id":"node-a","node_ip":"10.0.0.1","state":"ALIVE"},
		{"node_id":"node-b","node_ip":"10.0.0.2","state":"ALIVE"}]}}}`
	var gotAuth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = append(gotAuth, r.Header.Get(RayAuthHeader))
		_, _ = w.Write([]byte(nodes))
	}))
	defer srv.Close()

	rootA, rootB := t.TempDir(), t.TempDir()
	a := &RayPodEnv{TmpRayRoot: rootA, PodIP: "10.0.0.1", RayHeadAddr: srv.URL, AuthToken: "token-a"}
	b := &RayPodEnv{TmpRayRoot: rootB, PodIP: "10.0.0.2", RayHeadAddr: srv.URL}

	idA, err := a.FetchCurrentNodeID()
	require.NoError(t, err)
	idB, err := b.FetchCurrentNodeID()
	require.NoError(t, err)
	assert.Equal(t, "node-a", idA)
	assert.Equal(t, "node-b", idB)
	assert.Equal(t, []string{"Bearer token-a", ""}, gotAuth)

	assert.Equal(t, filepath.Join(rootA, "prev-logs"), a.PrevLogsPath())
	assert.Equal(t, filepath.Join(rootB, "prev-logs"), b.PrevLogsPath())

	// Leftover session logs move within each Pod's own temp dir.
	for _, root := range []string{rootA, rootB} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, "session_old", "logs"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "session_new"), 0o755))
	}
	require.NoError(t, a.MoveLeftoverSessionLogs(filepath.Join(rootA, "session_new"), idA))
	assert.DirExists(t, filepath.Join(rootA, "prev-logs", "session_old", "node-a", "logs"))
	assert.DirExists(t, filepath.Join(rootB, "session_old", "logs"), "B's temp dir must be untouched")
}

func TestRayPodEnv_K8sTokenPath(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("sa-token\n"), 0o600))
	env := &RayPodEnv{K8sTokenAuth: true, K8sTokenPath: tokenFile}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	require.NoError(t, env.SetRayAuthHeader(req))
	assert.Equal(t, "Bearer sa-token", req.Header.Get(RayAuthHeader))

	missing := &RayPodEnv{K8sTokenAuth: true, K8sTokenPath: filepath.Join(t.TempDir(), "none")}
	err := missing.SetRayAuthHeader(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "none")
}
