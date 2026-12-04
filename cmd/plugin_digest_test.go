package cmd

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pociinstaller "github.com/turbot/pipe-fittings/v2/ociinstaller"
	"github.com/turbot/tailpipe/internal/constants"
)

const testDigest = "sha256:766389c9dd892132c7e7b9124f446b9599a80863d466cd1d333a167dedf2c2b1"

func Test_digestResolvedPluginVersion(t *testing.T) {
	hex := strings.TrimPrefix(testDigest, "sha256:")
	tests := []struct {
		name         string
		arg          string
		wantImageRef string
	}{
		{"short name", "aws@" + testDigest, "/plugins/turbot/aws@sha256-" + hex},
		{"org and name", "turbot/aws@" + testDigest, "/plugins/turbot/aws@sha256-" + hex},
		{"other org", "acme/aws@" + testDigest, "/plugins/acme/aws@sha256-" + hex},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ref := pociinstaller.NewImageRef(tt.arg)
			require.NoError(t, ref.Validate())
			require.True(t, ref.IsDigest())

			resolved := digestResolvedPluginVersion(ref)

			// the digest is the constraint, so the install record keeps it
			assert.Equal(t, testDigest, resolved.Constraint)
			// the version tag the installer is given spells the very ref that was asked for
			installRef := pociinstaller.NewImageRef(resolved.GetVersionTag())
			assert.True(t, installRef.IsDigest())
			assert.Equal(t, testDigest, installRef.Digest())
			// (the registry host depends on the app, which is not set in a test)
			assert.True(t, strings.HasSuffix(installRef.DisplayImageRef(), tt.wantImageRef), installRef.DisplayImageRef())
			assert.Equal(t, ref.DisplayImageRef(), installRef.DisplayImageRef())
		})
	}
}

// a ref that is not a well-formed digest is refused with an error that names it, never read as a version
func Test_digestRefValidation(t *testing.T) {
	hex := strings.TrimPrefix(testDigest, "sha256:")
	tests := []struct {
		name    string
		arg     string
		wantErr string
	}{
		{"too short", "aws@sha256:abc", "invalid image digest"},
		{"upper case", "aws@sha256:" + strings.ToUpper(hex), "invalid image digest"},
		{"other algorithm", "aws@sha512:" + hex, "invalid image digest"},
		{"version and digest", "aws@1.2.0@" + testDigest, "cannot also name a version"},
		{"version", "aws@1.2.0", ""},
		{"constraint", "aws@^0.118", ""},
		{"latest", "aws", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ref := pociinstaller.NewImageRef(tt.arg)
			err := ref.Validate()
			if tt.wantErr == "" {
				assert.NoError(t, err)
				assert.False(t, ref.IsDigest())
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func Test_pinnedByDigestReport(t *testing.T) {
	r := pinnedByDigestReport("/plugins/turbot/aws@sha256-" + strings.TrimPrefix(testDigest, "sha256:"))

	assert.True(t, r.Skipped)
	assert.True(t, r.IsUpdateReport)
	assert.Equal(t, constants.InstallMessagePluginPinnedByDigest, r.SkipReason)
	// the printed skip text says the plugin is pinned by digest
	assert.Contains(t, strings.ToLower(r.String()), "pinned by digest")
	assert.Contains(t, r.String(), "aws@sha256-")
}
