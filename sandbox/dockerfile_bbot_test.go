package sandbox

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// BBOT's common Chromium dependency downloads an x86-64 snapshot even in an
// arm64 image. The image already installs Debian's native Chromium and points
// gowitness at it, so attempting the redundant download breaks --install-all-deps.
func TestDockerfileARM64GowitnessUsesNativeChromium(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")

	installAt := strings.Index(text, "    bbot -y --install-all-deps; \\")
	if installAt < 0 {
		t.Fatal("Dockerfile has no BBOT dependency installation step")
	}
	arm64At := strings.LastIndex(text[:installAt], `if [ "${TARGETARCH:-amd64}" = "arm64" ]; then`)
	originalGuard := `grep -Fqx '    deps_common = ["chromium"]' "$bbot_dir/modules/gowitness.py"; \`
	originalGuardAt := strings.Index(text, originalGuard)
	replacementGuard := `grep -Fqx '    deps_common = []' "$bbot_dir/modules/gowitness.py"; \`
	replacementGuardAt := strings.Index(text, replacementGuard)
	if arm64At < 0 || installAt < 0 || originalGuardAt < arm64At || replacementGuardAt < originalGuardAt || installAt < replacementGuardAt {
		t.Fatal("Dockerfile must remove gowitness's redundant Chromium dependency only in its guarded arm64 setup, before BBOT dependency installation")
	}
	if strings.Count(text, originalGuard) != 1 || strings.Count(text, replacementGuard) != 1 {
		t.Fatal("Dockerfile must have exactly one guarded arm64 gowitness Chromium dependency replacement")
	}

	for _, want := range []string{
		`apt-get install -y --no-install-recommends chromium;`,
		`sed -i 's/^    deps_common = \["chromium"\]$/    deps_common = []/' "$bbot_dir/modules/gowitness.py";`,
		`chromium --version;`,
		`chrome_path: /usr/bin/chromium`,
		`bbot --dry-run -t example.com -m wafw00f,paramminer_getparams,lightfuzz,sslcert,gowitness,retirejs --no-color`,
		`! grep -qE "Installing|ERRR|CRITICAL" /tmp/bbot-dry.log`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("Dockerfile missing %q", want)
		}
	}
	for _, unwanted := range []string{"--ignore-failed-deps", "--force-deps"} {
		if strings.Contains(text, unwanted) {
			t.Errorf("Dockerfile must not bypass BBOT dependency validation with %q", unwanted)
		}
	}
}
