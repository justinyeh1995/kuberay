package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveStopOn(t *testing.T) {
	tests := []struct {
		name        string
		mode        string
		stopOn      string
		want        string
		wantWarning bool
		wantErr     bool
	}{
		{name: "hostpath default", mode: modeHostPath, want: stopOnContainersExited},
		{name: "emptydir default", mode: modeEmptyDir, want: stopOnTerminating},
		{name: "hostpath explicit terminating", mode: modeHostPath, stopOn: stopOnTerminating, want: stopOnTerminating},
		{name: "hostpath explicit containers-exited", mode: modeHostPath, stopOn: stopOnContainersExited, want: stopOnContainersExited},
		{name: "emptydir explicit terminating", mode: modeEmptyDir, stopOn: stopOnTerminating, want: stopOnTerminating},
		{name: "emptydir explicit containers-exited warns", mode: modeEmptyDir, stopOn: stopOnContainersExited, want: stopOnContainersExited, wantWarning: true},
		{name: "unknown value", mode: modeHostPath, stopOn: "on-exit", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, warning, err := resolveStopOn(tt.mode, tt.stopOn)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantWarning, warning != "")
		})
	}
}
