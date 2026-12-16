package config

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/turbot/pipe-fittings/v2/versionfile"
)

const (
	coreLatest = "hub.tailpipe.io/plugins/turbot/core@latest"
	corePinned = "hub.tailpipe.io/plugins/turbot/core@0.3.0"
	awsLatest  = "hub.tailpipe.io/plugins/turbot/aws@latest"
	// repeat each lookup so a map order it depends on shows up (Go randomises it per range)
	lookupRepeats = 200
)

func coreFormats() map[string][]string {
	return map[string][]string{
		"format_types":   {"delimited", "jsonl", "grok"},
		"format_presets": {"delimited.default", "jsonl.default"},
		"sources":        {"file"},
	}
}

// coreByVersion is `tailpipe plugin install core@0.3.0` on top of the core@latest Tailpipe installs itself
func coreByVersion() map[string]*versionfile.InstalledVersion {
	return map[string]*versionfile.InstalledVersion{
		coreLatest: {Metadata: coreFormats()},
		corePinned: {Metadata: coreFormats()},
		awsLatest:  {Metadata: map[string][]string{"tables": {"aws_cloudtrail_log"}, "format_types": {"cloudtrail"}}},
	}
}

func TestResolvePluginForFormat(t *testing.T) {
	csv := &Format{Type: "delimited"}
	csv.FullName = "format.delimited.default"
	preset := &Format{Type: "delimited", PresetName: "delimited.default"}
	preset.FullName = "format.delimited.default"

	t.Run("a table plugin installed by version and as latest serves its own format, every time", func(t *testing.T) {
		for _, f := range []*Format{csv, preset} {
			for i := 0; i < lookupRepeats; i++ {
				got, err := resolvePluginForFormat(f, coreLatest, coreByVersion())
				require.NoError(t, err)
				require.Equal(t, coreLatest, got)
			}
		}
	})
	t.Run("the table plugin serves its format when only another stream of it is recorded as providing it", func(t *testing.T) {
		versions := map[string]*versionfile.InstalledVersion{corePinned: {Metadata: coreFormats()}}
		got, err := resolvePluginForFormat(csv, coreLatest, versions)
		require.NoError(t, err)
		require.Equal(t, coreLatest, got)
	})
	t.Run("another plugin's table uses the core stream Tailpipe installs, every time", func(t *testing.T) {
		for i := 0; i < lookupRepeats; i++ {
			got, err := resolvePluginForFormat(csv, awsLatest, coreByVersion())
			require.NoError(t, err)
			require.Equal(t, coreLatest, got)
		}
	})
	t.Run("a single provider is used", func(t *testing.T) {
		versions := map[string]*versionfile.InstalledVersion{coreLatest: {Metadata: coreFormats()}, awsLatest: {}}
		got, err := resolvePluginForFormat(csv, awsLatest, versions)
		require.NoError(t, err)
		require.Equal(t, coreLatest, got)
	})
	t.Run("more than one provider and none Tailpipe installs is an error naming them", func(t *testing.T) {
		versions := map[string]*versionfile.InstalledVersion{
			corePinned: {Metadata: coreFormats()},
			"hub.tailpipe.io/plugins/turbot/core@0.3.1": {Metadata: coreFormats()},
			awsLatest: {},
		}
		for i := 0; i < lookupRepeats; i++ {
			got, err := resolvePluginForFormat(csv, awsLatest, versions)
			require.Error(t, err)
			require.Empty(t, got)
			require.Contains(t, err.Error(), "cannot tell which plugin to use for format format.delimited.default")
			require.Contains(t, err.Error(), "core@0.3.0, hub.tailpipe.io/plugins/turbot/core@0.3.1")
		}
	})
	t.Run("no provider is an error", func(t *testing.T) {
		_, err := resolvePluginForFormat(csv, coreLatest, map[string]*versionfile.InstalledVersion{awsLatest: {}})
		require.EqualError(t, err, "error determining plugin for format format.delimited.default")
	})
	t.Run("a nil entry in the versions map is skipped", func(t *testing.T) {
		versions := coreByVersion()
		versions["hub.tailpipe.io/plugins/turbot/gone@latest"] = nil
		got, err := resolvePluginForFormat(csv, coreLatest, versions)
		require.NoError(t, err)
		require.Equal(t, coreLatest, got)
	})
}

func TestPluginLookupsAreStableWithTwoCores(t *testing.T) {
	versions := coreByVersion()
	for i := 0; i < lookupRepeats; i++ {
		p, ok := GetPluginForFormatType("jsonl", versions)
		require.True(t, ok)
		require.Equal(t, coreLatest, p)

		p, ok = GetPluginForFormatPreset("format.delimited.default", versions)
		require.True(t, ok)
		require.Equal(t, coreLatest, p)

		require.Equal(t, coreLatest, GetPluginForSourceType("file", versions))
		require.Equal(t, awsLatest, GetPluginForTable("aws_cloudtrail_log", versions))
	}
	_, ok := GetPluginForFormatType("nothing", versions)
	require.False(t, ok)
}
