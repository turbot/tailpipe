package parse

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/turbot/pipe-fittings/v2/app_specific"
	"github.com/turbot/tailpipe-plugin-sdk/grpc/proto"
	sdkparse "github.com/turbot/tailpipe-plugin-sdk/parse"
	"github.com/turbot/tailpipe-plugin-sdk/types"
)

// A plugin reports a source or connection field it does not have, with its place in the config (the SDK does this
// from v0.11.0). It can only name the right place if the config tailpipe hands over is positioned as in the file:
// these tests parse what tailpipe sends with the SDK's own parser, as the plugin does.

// testPluginConfig stands in for a plugin's config struct: like the real ones, it carries a remain field
type testPluginConfig struct {
	Remain     hcl.Body `hcl:",remain"`
	Bucket     *string  `hcl:"bucket,optional"`
	FileLayout *string  `hcl:"file_layout,optional"`
	Region     *string  `hcl:"region,optional"`
	Profile    *string  `hcl:"profile,optional"`
}

func (c *testPluginConfig) Validate() error    { return nil }
func (c *testPluginConfig) Identifier() string { return "test" }

const unknownFieldConfig = `connection "aws" "primary" {
  profile = "primary"

  # not a field of the connection
  %s
  region = "us-east-1"
}

partition "aws_alb_connection_log" "logs" {
  source "aws_s3_bucket" {
    connection = connection.aws.primary
    bucket     = "my-bucket"

    # not a field of the source
    %s

    file_layout = ` + "`flaws_%%{DATA:id}.json.gz`" + `
  }
}
`

// loadForPlugin loads the config and returns what tailpipe would send a plugin for the source and the connection (nil if
// the source has none)
func loadForPlugin(t *testing.T, configText string) (source, connection *proto.ConfigData) {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "plugins"), 0o755); err != nil { //nolint:gosec // a test-owned temp dir
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "plugins", "versions.json"), []byte(`{"plugins": {}, "struct_version": 20220411}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.tpc"), []byte(configText), 0o600); err != nil {
		t.Fatal(err)
	}
	oldInstallDir := app_specific.InstallDir
	app_specific.InstallDir = dir
	t.Cleanup(func() { app_specific.InstallDir = oldInstallDir })

	cfg, ew := parseTailpipeConfig(dir)
	if ew.Error != nil {
		t.Fatalf("failed to load the config: %v", ew.Error)
	}
	partition := cfg.Partitions["aws_alb_connection_log.logs"]
	if partition == nil {
		t.Fatalf("the partition was not loaded: %+v", cfg.Partitions)
	}
	if partition.Source.Connection == nil {
		return partition.Source.ToProto(), nil
	}
	return partition.Source.ToProto(), partition.Source.Connection.ToProto()
}

// lineOf is the 1-based line of the first line of the text containing s
func lineOf(t *testing.T, text, s string) int {
	t.Helper()
	for i, line := range strings.Split(text, "\n") {
		if strings.Contains(line, s) {
			return i + 1
		}
	}
	t.Fatalf("%q is not in the config", s)
	return 0
}

func parseSource(data *proto.ConfigData) error {
	d, err := types.ConfigDataFromProto[*types.SourceConfigData](data)
	if err != nil {
		return err
	}
	return sdkparse.ParseConfigIntoTarget(d, &testPluginConfig{})
}

func parseConnection(data *proto.ConfigData) error {
	d, err := types.ConfigDataFromProto[*types.ConnectionConfigData](data)
	if err != nil {
		return err
	}
	return sdkparse.ParseConfigIntoTarget(d, &testPluginConfig{})
}

func TestUnknownFieldIsReportedWhereItIsInTheFile(t *testing.T) {
	text := fmt.Sprintf(unknownFieldConfig, `profile2 = "x"`, `bucketz = "x"`)
	// the attributes are read from a map: repeat so the order they come in does not matter
	for range 20 {
		source, connection := loadForPlugin(t, text)

		err := parseSource(source)
		wantAt := fmt.Sprintf("config.tpc:%d,", lineOf(t, text, "bucketz"))
		if err == nil || !strings.Contains(err.Error(), `"bucketz"`) || !strings.Contains(err.Error(), wantAt) {
			t.Fatalf("source error = %v, want one naming bucketz at %s", err, wantAt)
		}

		err = parseConnection(connection)
		wantAt = fmt.Sprintf("config.tpc:%d,", lineOf(t, text, "profile2"))
		if err == nil || !strings.Contains(err.Error(), `"profile2"`) || !strings.Contains(err.Error(), wantAt) {
			t.Fatalf("connection error = %v, want one naming profile2 at %s", err, wantAt)
		}
	}
}

func TestUnknownFieldColumnIsWhereItIsInTheFile(t *testing.T) {
	text := fmt.Sprintf(unknownFieldConfig, `profile2 = "x"`, `bucketz = "x"`)
	source, connection := loadForPlugin(t, text)
	// the name is indented two spaces in the connection and four in the source: columns start at 1
	if err := parseConnection(connection); err == nil || !strings.Contains(err.Error(), fmt.Sprintf(":%d,3-11)", lineOf(t, text, "profile2"))) {
		t.Errorf("connection error = %v, want the field's columns 3-11", err)
	}
	if err := parseSource(source); err == nil || !strings.Contains(err.Error(), fmt.Sprintf(":%d,5-12)", lineOf(t, text, "bucketz"))) {
		t.Errorf("source error = %v, want the field's columns 5-12", err)
	}
}

func TestValidSourceAndConnectionFieldsAreNotReported(t *testing.T) {
	// a comment where the typo was: the same config, with only fields the plugin has
	text := fmt.Sprintf(unknownFieldConfig, `# profile_2 would be wrong`, `# bucketz would be wrong`)
	source, connection := loadForPlugin(t, text)
	if err := parseSource(source); err != nil {
		t.Errorf("a source with only valid fields was reported: %v", err)
	}
	if err := parseConnection(connection); err != nil {
		t.Errorf("a connection with only valid fields was reported: %v", err)
	}
}

// a connection with no attributes has nothing for the plugin to report: it still gets a range
func TestConnectionWithoutAttributesKeepsItsDeclRange(t *testing.T) {
	text := "connection \"aws\" \"empty\" {\n}\n\npartition \"aws_alb_connection_log\" \"logs\" {\n  source \"aws_s3_bucket\" {\n    connection = connection.aws.empty\n  }\n}\n"
	_, connection := loadForPlugin(t, text)
	if len(connection.Hcl) != 0 {
		t.Errorf("hcl = %q, want none", connection.Hcl)
	}
	if connection.Range == nil || connection.Range.Start.Line != 1 {
		t.Errorf("range = %+v, want the block's, starting on line 1", connection.Range)
	}
}

// a block written on one line holds its own opening and closing: the plugin must be sent only the field in it
func TestOneLineBlocks(t *testing.T) {
	t.Run("a valid connection", func(t *testing.T) {
		text := `connection "aws" "primary" { profile = "primary" }

partition "aws_alb_connection_log" "logs" {
  source "aws_s3_bucket" {
    connection = connection.aws.primary
    bucket     = "my-bucket"
  }
}
`
		_, connection := loadForPlugin(t, text)
		if err := parseConnection(connection); err != nil {
			t.Errorf("a valid connection was reported: %v", err)
		}
	})
	t.Run("an unknown connection field", func(t *testing.T) {
		text := `connection "aws" "primary" { profile2 = "primary" }

partition "aws_alb_connection_log" "logs" {
  source "aws_s3_bucket" {
    connection = connection.aws.primary
  }
}
`
		_, connection := loadForPlugin(t, text)
		want := fmt.Sprintf(":1,%d-%d)", strings.Index(text, "profile2")+1, strings.Index(text, "profile2")+1+len("profile2"))
		if err := parseConnection(connection); err == nil || !strings.Contains(err.Error(), `"profile2"`) || !strings.Contains(err.Error(), want) {
			t.Errorf("connection error = %v, want one naming profile2, ending %s", err, want)
		}
	})
	t.Run("a valid source", func(t *testing.T) {
		text := `partition "aws_alb_connection_log" "logs" {
  source "aws_s3_bucket" { bucket = "my-bucket" }
}
`
		source, _ := loadForPlugin(t, text)
		if err := parseSource(source); err != nil {
			t.Errorf("a valid source was reported: %v", err)
		}
	})
	t.Run("a valid source with a grok value", func(t *testing.T) {
		text := "partition \"aws_alb_connection_log\" \"logs\" {\n  source \"aws_s3_bucket\" { file_layout = `flaws_%{DATA:id}.json.gz` }\n}\n"
		source, _ := loadForPlugin(t, text)
		if err := parseSource(source); err != nil {
			t.Errorf("a valid source was reported: %v", err)
		}
	})
	t.Run("an unknown source field", func(t *testing.T) {
		text := `partition "aws_alb_connection_log" "logs" {
  source "aws_s3_bucket" { bucketz = "my-bucket" }
}
`
		source, _ := loadForPlugin(t, text)
		want := fmt.Sprintf(":2,%d-%d)", strings.Index(text, "bucketz")-strings.Index(text, "  source")+1, strings.Index(text, "bucketz")-strings.Index(text, "  source")+1+len("bucketz"))
		if err := parseSource(source); err == nil || !strings.Contains(err.Error(), `"bucketz"`) || !strings.Contains(err.Error(), want) {
			t.Errorf("source error = %v, want one naming bucketz, ending %s", err, want)
		}
	})
}
