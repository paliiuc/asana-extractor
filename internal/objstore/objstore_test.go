package objstore

import (
	"testing"
)

func TestKeyLayout(t *testing.T) {
	tests := []struct {
		prefix string
		runID  string
		subdir string
		gid    string
		want   string
	}{
		{
			prefix: "",
			runID:  "R",
			subdir: "users",
			gid:    "1",
			want:   "R/users/1.json",
		},
		{
			prefix: "p",
			runID:  "R",
			subdir: "projects",
			gid:    "2",
			want:   "p/R/projects/2.json",
		},
		{
			prefix: "a/b",
			runID:  "R",
			subdir: "users",
			gid:    "9",
			want:   "a/b/R/users/9.json",
		},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			got := Key(tt.prefix, tt.runID, tt.subdir, tt.gid)
			if got != tt.want {
				t.Errorf("Key(%q, %q, %q, %q) = %q, want %q", tt.prefix, tt.runID, tt.subdir, tt.gid, got, tt.want)
			}
		})
	}
}
