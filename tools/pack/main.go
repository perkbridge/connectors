// Command pack builds the zip of a connector release from its git tag. Every
// run on the same commit gives the same bytes, so anyone can compare the
// SHA-256 with the one PerkBridge signed:
//
//	cd tools/pack && go run . -connector bybit -version 1.0.0
//
// Only committed files get in. -ref packs another commit for a trial; such a
// zip is not a release.
package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"flag"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

func main() {
	name := flag.String("connector", "", "the connector's folder")
	version := flag.String("version", "", "the released version, such as 1.0.0")
	ref := flag.String("ref", "", "pack this commit instead of the tag: a trial, not a release")
	out := flag.String("out", ".", "the folder for the zip")
	flag.Parse()
	r, err := run(".", *name, *version, *ref, *out)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pack:", err)
		os.Exit(1)
	}
	fmt.Printf("file    %s\ncommit  %s\nsize    %d\nsha256  %s\n", r.file, r.commit, r.size, r.sha256)
	if *ref != "" {
		fmt.Println("This is a trial: a release is packed from its tag.")
	}
}

type result struct {
	file, commit, sha256 string
	size                 int
}

var (
	reName    = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)
	reVersion = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)
	// A release holds source only, and nothing that changes where it is built from.
	refused = []string{".a", ".o", ".so", ".syso", ".exe", ".zip", ".pem", ".key", ".env"}
)

func run(repo, name, version, ref, out string) (result, error) {
	if !reName.MatchString(name) || !reVersion.MatchString(version) {
		return result{}, fmt.Errorf("give -connector and -version, such as -connector bybit -version 1.0.0")
	}
	from := ref
	if from == "" {
		from = "refs/tags/" + name + "/v" + version
	}
	commit, err := git(repo, "rev-parse", "--verify", "--end-of-options", from+"^{commit}")
	if err != nil {
		return result{}, fmt.Errorf("no commit %s: %w", from, err)
	}
	r := result{commit: strings.TrimSpace(string(commit)), file: filepath.Join(out, name+"-"+version+".zip")}
	if ref != "" {
		r.file = filepath.Join(out, name+"-"+version+"-trial-"+r.commit[:12]+".zip")
	}
	files, err := read(repo, r.commit, name)
	if err != nil {
		return result{}, err
	}
	license, err := git(repo, "cat-file", "blob", r.commit+":LICENSE")
	if err != nil {
		return result{}, err
	}
	if err := check(name, version, files, license); err != nil {
		return result{}, err
	}
	zipped, err := pack(files)
	if err != nil {
		return result{}, err
	}
	r.size, r.sha256 = len(zipped), fmt.Sprintf("%x", sha256.Sum256(zipped))
	return r, os.WriteFile(r.file, zipped, 0o644)
}

type file struct {
	path string
	data []byte
}

// read returns the committed files of the folder, sorted by path.
func read(repo, commit, folder string) ([]file, error) {
	list, err := git(repo, "ls-tree", "-r", "-z", "--full-tree", commit, "--", folder+"/")
	if err != nil {
		return nil, err
	}
	var files []file
	for line := range strings.SplitSeq(strings.TrimSuffix(string(list), "\x00"), "\x00") {
		about, name, ok := strings.Cut(line, "\t")
		f := strings.Fields(about)
		if !ok || len(f) != 3 {
			return nil, fmt.Errorf("the folder %s is not in this commit", folder)
		}
		if f[1] != "blob" || f[0] != "100644" && f[0] != "100755" {
			return nil, fmt.Errorf("%s: only plain files are packed, no links and no submodules", name)
		}
		data, err := git(repo, "cat-file", "blob", f[2])
		if err != nil {
			return nil, err
		}
		files = append(files, file{strings.TrimPrefix(name, folder+"/"), data})
	}
	slices.SortFunc(files, func(a, b file) int { return strings.Compare(a.path, b.path) })
	return files, nil
}

// check finds what the platform or the list of releases would refuse later.
// The platform's own upload check stays the one that counts.
func check(name, version string, files []file, license []byte) error {
	has := map[string][]byte{}
	for _, f := range files {
		has[f.path] = f.data
		if base := path.Base(f.path); base == "go.work" || base == "go.work.sum" || strings.HasPrefix(f.path, "vendor/") || strings.HasPrefix(base, ".env") || slices.Contains(refused, path.Ext(base)) {
			return fmt.Errorf("%s does not belong in a release", f.path)
		}
	}
	for _, need := range []string{"connector.yaml", "go.mod", "go.sum", "README.md", "CHANGELOG.md", "LICENSE"} {
		if has[need] == nil {
			return fmt.Errorf("%s/%s is missing", name, need)
		}
	}
	line := func(file, pattern string) bool {
		return regexp.MustCompile(`(?m)^` + pattern + `\s*$`).Match(has[file])
	}
	switch {
	case !bytes.Equal(has["LICENSE"], license):
		return fmt.Errorf("%s/LICENSE differs from the repository's", name)
	case !line("connector.yaml", "name: "+name):
		return fmt.Errorf("connector.yaml: the name must be %s", name)
	case !line("connector.yaml", "language: go"):
		return fmt.Errorf("connector.yaml: the language must be go")
	case !line("go.mod", "module github.com/perkbridge/connectors/"+name):
		return fmt.Errorf("go.mod: the module must be github.com/perkbridge/connectors/%s", name)
	case regexp.MustCompile(`(?m)^\s*replace\b`).Match(has["go.mod"]):
		return fmt.Errorf("go.mod: the platform refuses replace")
	case !line("CHANGELOG.md", "## "+regexp.QuoteMeta(version)):
		return fmt.Errorf("CHANGELOG.md has no heading \"## %s\"", version)
	}
	return nil
}

// pack writes the files without compression, times and modes: compressed bytes
// may differ from one Go version to the next.
func pack(files []file) ([]byte, error) {
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	for _, f := range files {
		size := uint64(len(f.data))
		e, err := w.CreateRaw(&zip.FileHeader{Name: f.path, Method: zip.Store, CRC32: crc32.ChecksumIEEE(f.data),
			CompressedSize64: size, UncompressedSize64: size})
		if err != nil {
			return nil, err
		}
		if _, err := e.Write(f.data); err != nil {
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func git(repo string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"-C", repo, "--no-replace-objects"}, args...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}
