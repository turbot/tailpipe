package config

import (
	"fmt"
	"sort"
	"strings"

	"github.com/turbot/pipe-fittings/v2/ociinstaller"
	"github.com/turbot/pipe-fittings/v2/versionfile"
	tpconstants "github.com/turbot/tailpipe/internal/constants"
)

// pluginsWithMetadata returns the name of every installed plugin whose recorded metadata lists value under key,
// sorted by name. An installed plugin can appear more than once (core@latest beside core@0.3.0), and the plugin
// versions map has no order, so a lookup that took the first match would pick one at random.
func pluginsWithMetadata(versionMap map[string]*versionfile.InstalledVersion, key string, match func(string) bool) []string {
	var names []string
	for pluginName, version := range versionMap {
		if version == nil {
			continue
		}
		for _, v := range version.Metadata[key] {
			if match(v) {
				names = append(names, pluginName)
				break
			}
		}
	}
	sort.Strings(names)
	return names
}

// preferredPlugin picks one of the candidate plugins the same way every time: the core plugin stream
// Tailpipe installs and keeps up to date if it is a candidate, else the first by name.
// The candidates must be sorted, and are not empty.
func preferredPlugin(candidates []string) string {
	core := tpconstants.CorePluginFullName()
	for _, c := range candidates {
		if c == core {
			return c
		}
	}
	return candidates[0]
}

// pluginKey identifies a plugin whatever stream or version of it is installed, as "<org>/<name>"
func pluginKey(pluginName string) string {
	org, name, _ := ociinstaller.NewImageRef(pluginName).GetOrgNameAndStream()
	return org + "/" + name
}

// ResolvePluginForFormat determines the plugin which serves the given format for a table of tablePlugin.
// A table plugin which is installed more than once (core@latest beside core@0.3.0) serves its own formats as
// itself. Otherwise, if more than one installed plugin provides the format, it is the core plugin stream Tailpipe
// keeps installed when that is one of them, and an error naming the plugins when it is not: the format is never
// served by whichever plugin a map happened to list first.
func ResolvePluginForFormat(format *Format, tablePlugin string) (string, error) {
	return resolvePluginForFormat(format, tablePlugin, GlobalConfig.PluginVersions)
}

func resolvePluginForFormat(format *Format, tablePlugin string, versionMap map[string]*versionfile.InstalledVersion) (string, error) {
	var candidates []string
	if format.PresetName != "" {
		// presets are always provided by the plugin which defines the preset
		candidates = formatPresetPlugins(format.PresetName, versionMap)
	} else {
		candidates = formatTypePlugins(format.Type, versionMap)
	}

	if len(candidates) == 0 {
		return "", fmt.Errorf("error determining plugin for format %s", format.FullName)
	}

	// the table plugin serves the format if it is one of the candidates, under whichever stream it is installed
	if tablePlugin != "" {
		for _, c := range candidates {
			if pluginKey(c) == pluginKey(tablePlugin) {
				return tablePlugin, nil
			}
		}
	}
	if len(candidates) == 1 {
		return candidates[0], nil
	}

	core := tpconstants.CorePluginFullName()
	for _, c := range candidates {
		if c == core {
			return c, nil
		}
	}

	return "", fmt.Errorf("cannot tell which plugin to use for format %s: it is provided by more than one installed plugin (%s) - remove all but one of them with `tailpipe plugin uninstall`", format.FullName, strings.Join(candidates, ", "))
}

func formatPresetPlugins(fullName string, versionMap map[string]*versionfile.InstalledVersion) []string {
	// remove the prefix as the presets registered in the version file do not have them
	fullName = strings.TrimPrefix(fullName, "format.")
	return pluginsWithMetadata(versionMap, "format_presets", func(p string) bool { return p == fullName })
}

func formatTypePlugins(typeName string, versionMap map[string]*versionfile.InstalledVersion) []string {
	return pluginsWithMetadata(versionMap, "format_types", func(t string) bool { return t == typeName })
}
