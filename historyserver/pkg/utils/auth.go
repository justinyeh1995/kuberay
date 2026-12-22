package utils

import (
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
)

const (
	RayTokenMountPath                 = "/var/run/secrets/ray.io/serviceaccount"
	RAY_ENABLE_K8S_TOKEN_AUTH_ENV_VAR = "RAY_ENABLE_K8S_TOKEN_AUTH"
	RAY_AUTH_TOKEN_ENV_VAR            = "RAY_AUTH_TOKEN"
	RAY_AUTH_MODE_ENV_VAR             = "RAY_AUTH_MODE"

	RAY_AUTH_TOKEN_SECRET_KEY = "auth_token"
	RayAuthModeToken          = "token"
	RayAuthHeader             = "x-ray-authorization"
	RayK8sTokenPath           = RayTokenMountPath + "/token"
)

// errRayAuthConfig marks a failure to resolve the collector's own Dashboard
// credential, as opposed to the Dashboard rejecting a credential we did send.
var errRayAuthConfig = errors.New("ray dashboard credential is misconfigured")

func isRayAuthEnabled() bool {
	return strings.EqualFold(os.Getenv(RAY_AUTH_MODE_ENV_VAR), RayAuthModeToken)
}

func isK8sTokenAuthEnabled() bool {
	enabled, err := strconv.ParseBool(os.Getenv(RAY_ENABLE_K8S_TOKEN_AUTH_ENV_VAR))
	return err == nil && enabled
}

func getRayAuthToken() (string, error) {
	return RayPodEnvFromOS().rayAuthToken()
}

// SetRayAuthHeader sets the Ray Dashboard credential from the process
// environment on req. See RayPodEnv.SetRayAuthHeader.
func SetRayAuthHeader(req *http.Request) error {
	return RayPodEnvFromOS().SetRayAuthHeader(req)
}

func IsAuthFailure(statusCode int) bool {
	return statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden
}
