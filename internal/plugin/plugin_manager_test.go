package plugin

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/turbot/pipe-fittings/v2/app_specific"
	pplugin "github.com/turbot/pipe-fittings/v2/plugin"
	"github.com/turbot/pipe-fittings/v2/versionfile"
	"github.com/turbot/tailpipe/internal/config"
	"github.com/turbot/tailpipe/internal/constants"
)

func TestCorePluginSatisfiesConstraint(t *testing.T) {
	const fullName = "hub.tailpipe.io/plugins/turbot/core@latest"
	const constraint = ">=0.2.0"

	tests := []struct {
		name          string
		plugins       map[string]*versionfile.InstalledVersion
		wantSatisfied bool
		wantAction    string
		wantErr       bool
	}{
		{
			name:       "core plugin missing from the versions record is reinstalled, not a panic",
			plugins:    map[string]*versionfile.InstalledVersion{},
			wantAction: "Installing",
		},
		{
			name: "record holds only other plugins",
			plugins: map[string]*versionfile.InstalledVersion{
				"hub.tailpipe.io/plugins/turbot/aws@latest": {Version: "1.0.0"},
			},
			wantAction: "Installing",
		},
		{
			name:       "nil plugins map",
			plugins:    nil,
			wantAction: "Installing",
		},
		{
			name:       "nil entry",
			plugins:    map[string]*versionfile.InstalledVersion{fullName: nil},
			wantAction: "Installing",
		},
		{
			name:          "version satisfies the constraint",
			plugins:       map[string]*versionfile.InstalledVersion{fullName: {Version: "0.3.0"}},
			wantSatisfied: true,
		},
		{
			name:          "local version is accepted",
			plugins:       map[string]*versionfile.InstalledVersion{fullName: {Version: "local"}},
			wantSatisfied: true,
		},
		{
			name:       "version too old is updated",
			plugins:    map[string]*versionfile.InstalledVersion{fullName: {Version: "0.1.0"}},
			wantAction: "Updating",
		},
		{
			name:    "unparseable version is an error",
			plugins: map[string]*versionfile.InstalledVersion{fullName: {Version: "not-a-version"}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pv := &versionfile.PluginVersionFile{Plugins: tt.plugins}
			satisfied, action, err := corePluginSatisfiesConstraint(pv, fullName, constraint)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if satisfied != tt.wantSatisfied {
				t.Errorf("satisfied = %v, want %v", satisfied, tt.wantSatisfied)
			}
			if action != tt.wantAction {
				t.Errorf("action = %q, want %q", action, tt.wantAction)
			}
		})
	}
}

// The minimum core version is the first static, pure-Go core: an older, DuckDB-linked core is updated.
func TestCorePluginMinimumVersion(t *testing.T) {
	const fullName = "hub.tailpipe.io/plugins/turbot/core@latest"
	constraint := constants.CorePluginRequiredVersionConstraint()

	tests := []struct {
		version       string
		wantSatisfied bool
		wantAction    string
	}{
		{"0.2.11", false, "Updating"},
		{"0.2.10", false, "Updating"},
		{"0.3.0", true, ""},
		{"0.3.1", true, ""},
	}
	for _, tt := range tests {
		t.Run(tt.version, func(t *testing.T) {
			pv := &versionfile.PluginVersionFile{Plugins: map[string]*versionfile.InstalledVersion{fullName: {Version: tt.version}}}
			satisfied, action, err := corePluginSatisfiesConstraint(pv, fullName, constraint)
			if err != nil {
				t.Fatal(err)
			}
			if satisfied != tt.wantSatisfied || action != tt.wantAction {
				t.Fatalf("got (%v, %q), want (%v, %q)", satisfied, action, tt.wantSatisfied, tt.wantAction)
			}
		})
	}
}

// With core installed by version beside core@latest, a custom CSV or JSONL table (whose table plugin is core@latest)
// was handed to the core plugin as a regex format whenever the version map happened to list the pinned core first,
// and saved no rows. The table plugin serves its own format, whatever order the map has.
func TestFormatToProtoWithCoreInstalledByVersion(t *testing.T) {
	const pinned = "hub.tailpipe.io/plugins/turbot/core@0.3.0"
	coreMetadata := func() map[string][]string {
		return map[string][]string{"format_types": {"delimited", "jsonl"}}
	}
	prev := config.GlobalConfig
	t.Cleanup(func() { config.GlobalConfig = prev })
	// a plugin started by mistake must fail the test, not panic on an unset install dir
	prevInstallDir := app_specific.InstallDir
	app_specific.InstallDir = t.TempDir()
	t.Cleanup(func() { app_specific.InstallDir = prevInstallDir })
	config.GlobalConfig = config.NewTailpipeConfig()
	config.GlobalConfig.PluginVersions = map[string]*versionfile.InstalledVersion{
		constants.CorePluginFullName(): {Metadata: coreMetadata()},
		pinned:                         {Metadata: coreMetadata()},
		"hub.tailpipe.io/plugins/turbot/aws@latest": {Metadata: map[string][]string{"format_types": {"cloudtrail"}}},
	}

	format := &config.Format{Type: "delimited"}
	format.ShortName = "default"
	format.FullName = "format.delimited.default"

	pm := NewPluginManager()
	core := pplugin.NewPlugin(constants.CorePluginInstallStream())
	for i := 0; i < 200; i++ {
		got, err := pm.formatToProto(context.Background(), format, core)
		require.NoError(t, err)
		require.Equal(t, format.ToProto(), got, "the table plugin serves its own format")
	}

	t.Run("a format two installed plugins provide and Tailpipe cannot choose between is an error", func(t *testing.T) {
		config.GlobalConfig.PluginVersions = map[string]*versionfile.InstalledVersion{
			pinned: {Metadata: coreMetadata()},
			"hub.tailpipe.io/plugins/turbot/core@0.3.1": {Metadata: coreMetadata()},
		}
		aws := pplugin.NewPlugin("aws@latest")
		got, err := pm.formatToProto(context.Background(), format, aws)
		require.Nil(t, got)
		require.ErrorContains(t, err, "cannot tell which plugin to use for format format.delimited.default")
	})
}
