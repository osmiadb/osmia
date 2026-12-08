package version

import (
	"runtime/debug"
	"testing"
)

func TestResolveVersion(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		linked string
		info   *debug.BuildInfo
		ok     bool
		want   string
	}{
		{
			name:   "ldflags release version wins",
			linked: "1.2.0",
			info:   &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}},
			ok:     true,
			want:   "1.2.0",
		},
		{
			name: "no build info returns 0.0.0",
			ok:   false,
			want: "0.0.0",
		},
		{
			name: "local devel build returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "local VCS build on a git tag has empty module sum and returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v1.2.0", Sum: ""}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "installed pre-stable release module returns SemVer without v",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v0.1.0", Sum: "h1:abc="}},
			ok:   true,
			want: "0.1.0",
		},
		{
			name: "installed stable release module returns SemVer without v",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v1.12.3", Sum: "h1:abc="}},
			ok:   true,
			want: "1.12.3",
		},
		{
			name: "installed pseudo-version module returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v0.0.0-20261208000000-abcdef123456", Sum: "h1:abc="}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "installed post-tag pseudo-version module returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v1.2.1-0.20261208000000-abcdef123456", Sum: "h1:abc="}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "dirty or pre-release or invalid tags return 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v1.2.0+dirty", Sum: "h1:abc="}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "v0.0.0 sentinel returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v0.0.0", Sum: "h1:abc="}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "major v2 or leading zero or two-part tag returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v2.0.0", Sum: "h1:abc="}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "leading zero segment returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v1.02.0", Sum: "h1:abc="}},
			ok:   true,
			want: "0.0.0",
		},
		{
			name: "two-segment tag returns 0.0.0",
			info: &debug.BuildInfo{Main: debug.Module{Version: "v26.1", Sum: "h1:abc="}},
			ok:   true,
			want: "0.0.0",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := resolveVersion(tc.linked, func() (*debug.BuildInfo, bool) {
				return tc.info, tc.ok
			})
			if got != tc.want {
				t.Errorf("resolveVersion(%q, %+v) = %q, want %q", tc.linked, tc.info, got, tc.want)
			}
		})
	}
}
