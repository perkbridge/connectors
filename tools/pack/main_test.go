package main

import (
	"archive/zip"
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// repo is a repository with one connector that is released as 1.0.0.
func repo(t *testing.T, change map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"LICENSE": "terms\n", "acme/LICENSE": "terms\n", "acme/README.md": "# Acme\n", "acme/CHANGELOG.md": "# Changes\n\n## 1.0.0\n\nFirst.\n",
		"acme/connector.yaml": "name: acme\nlanguage: go\n", "acme/go.mod": "module github.com/perkbridge/connectors/acme\n\ngo 1.27\n", "acme/go.sum": "",
		"acme/cmd/acme/main.go": "package main\n\nfunc main() {}\n", "other/secret.txt": "not part of acme\n",
	}
	for name, text := range change {
		files[name] = text
	}
	for name, text := range files {
		write(t, dir, name, text)
	}
	do(t, dir, "init", "-q")
	commit(t, dir)
	do(t, dir, "tag", "acme/v1.0.0")
	return dir
}

func write(t *testing.T, dir, name, text string) {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

func do(t *testing.T, dir string, args ...string) {
	t.Helper()
	if _, err := git(dir, args...); err != nil {
		t.Fatal(err)
	}
}

func commit(t *testing.T, dir string) {
	t.Helper()
	do(t, dir, "add", "-A")
	do(t, dir, "-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "x")
}

// The bytes are the same in every repository, on every machine and with every
// Go version: this sum may change only with the format of the zip.
const golden = "608f53d425487fbf781e225f120c5783c71e28a0da494e58c5fccd8d69b6d7ef"

func TestPackIsTheSameEverywhere(t *testing.T) {
	for range 2 {
		dir, out := repo(t, nil), t.TempDir()
		write(t, dir, "acme/untracked.go", "package acme\n")
		write(t, dir, "acme/README.md", "changed and not committed\n")
		r, err := run(dir, "acme", "1.0.0", "", out)
		if err != nil {
			t.Fatal(err)
		}
		if r.sha256 != golden {
			t.Errorf("sha256 %s, want %s", r.sha256, golden)
		}
		data, err := os.ReadFile(r.file)
		if err != nil {
			t.Fatal(err)
		}
		z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, f := range z.File {
			names = append(names, f.Name)
		}
		if got := strings.Join(names, " "); got != "CHANGELOG.md LICENSE README.md cmd/acme/main.go connector.yaml go.mod go.sum" {
			t.Errorf("files: %s", got)
		}
		readme, err := z.Open("README.md")
		if err != nil {
			t.Fatal(err)
		}
		text := make([]byte, 7)
		if _, err := readme.Read(text); string(text) != "# Acme\n" {
			t.Errorf("README.md: %q, %v", text, err)
		}
	}
}

func TestPackRefuses(t *testing.T) {
	for name, c := range map[string]struct {
		change map[string]string
		want   string
	}{
		"another name":      {map[string]string{"acme/connector.yaml": "name: acme-2\nlanguage: go\n"}, "the name must be acme"},
		"another module":    {map[string]string{"acme/go.mod": "module example.com/x\n"}, "the module must be"},
		"replace":           {map[string]string{"acme/go.mod": "module github.com/perkbridge/connectors/acme\nreplace a => ../b\n"}, "refuses replace"},
		"workspace":         {map[string]string{"acme/go.work": "go 1.27\n"}, "does not belong"},
		"login file":        {map[string]string{"acme/.env.local": "x"}, "does not belong"},
		"login file 2":      {map[string]string{"acme/prod.env": "x"}, "does not belong"},
		"compiled":          {map[string]string{"acme/x.syso": "x"}, "does not belong"},
		"no change listed":  {map[string]string{"acme/CHANGELOG.md": "## 0.9.0\n"}, "no heading"},
		"different license": {map[string]string{"acme/LICENSE": "other\n"}, "LICENSE differs"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(repo(t, c.change), "acme", "1.0.0", "", t.TempDir())
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%v, want %q", err, c.want)
			}
		})
	}
	dir := repo(t, nil)
	if r, err := run(dir, "acme", "1.0.0", "HEAD", t.TempDir()); err != nil || !strings.Contains(r.file, "-trial-") {
		t.Errorf("a trial must not look like a release: %+v, %v", r, err)
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(dir, "acme/link")); err != nil {
		t.Fatal(err)
	}
	commit(t, dir)
	for _, c := range [][3]string{{"acme", "1.0.1", ""}, {"nobody", "1.0.0", "HEAD"}, {"../acme", "1.0.0", "HEAD"}, {"acme", "1.0.0", "HEAD"}, {"acme", "1.0", ""}} {
		if r, err := run(dir, c[0], c[1], c[2], t.TempDir()); err == nil {
			t.Errorf("%v: packed %+v", c, r)
		}
	}
	if _, err := run(dir, "acme", "1.0.0", "", t.TempDir()); err != nil {
		t.Errorf("the tag is still the old commit: %v", err)
	}
}
