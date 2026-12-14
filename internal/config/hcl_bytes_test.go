package config

import (
	"reflect"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/turbot/pipe-fittings/v2/hclhelpers"
)

const hclBytesTestSource = `partition "t" "p" {
  source "file" {
    format = format.delimited.f

    paths       = ["a"]
    # a comment
    file_layout = "b"
    bad         = <<EOT
one
EOT
    extra {
      x = 1
    }
  }
}
`

func lineRange(start, end int) hcl.Range {
	return hcl.Range{Filename: "c.tpc", Start: hcl.Pos{Line: start, Column: 5}, End: hcl.Pos{Line: end, Column: 9}}
}

func TestHclBytesForLineRanges(t *testing.T) {
	tests := []struct {
		name   string
		ranges []hcl.Range
		want   *HclBytes
	}{
		{
			name:   "a single line",
			ranges: []hcl.Range{lineRange(5, 5)},
			want: &HclBytes{
				Hcl:   []byte("    paths       = [\"a\"]\n"),
				Range: hclhelpers.NewRange(hcl.Range{Filename: "c.tpc", Start: hcl.Pos{Line: 5, Column: 1, Byte: 71}, End: hcl.Pos{Line: 5, Column: 24, Byte: 94}}),
			},
		},
		{
			name:   "lines between the ranges stay in place, blank",
			ranges: []hcl.Range{lineRange(5, 5), lineRange(7, 7)},
			want: &HclBytes{
				Hcl:   []byte("    paths       = [\"a\"]\n\n    file_layout = \"b\"\n"),
				Range: hclhelpers.NewRange(hcl.Range{Filename: "c.tpc", Start: hcl.Pos{Line: 5, Column: 1, Byte: 71}, End: hcl.Pos{Line: 7, Column: 22, Byte: 132}}),
			},
		},
		{
			name:   "the order of the ranges does not matter",
			ranges: []hcl.Range{lineRange(7, 7), lineRange(5, 5)},
			want: &HclBytes{
				Hcl:   []byte("    paths       = [\"a\"]\n\n    file_layout = \"b\"\n"),
				Range: hclhelpers.NewRange(hcl.Range{Filename: "c.tpc", Start: hcl.Pos{Line: 5, Column: 1, Byte: 71}, End: hcl.Pos{Line: 7, Column: 22, Byte: 132}}),
			},
		},
		{
			name:   "a multi-line range",
			ranges: []hcl.Range{lineRange(11, 13)},
			want: &HclBytes{
				Hcl:   []byte("    extra {\n      x = 1\n    }\n"),
				Range: hclhelpers.NewRange(hcl.Range{Filename: "c.tpc", Start: hcl.Pos{Line: 11, Column: 1, Byte: 165}, End: hcl.Pos{Line: 13, Column: 6, Byte: 194}}),
			},
		},
		{
			name:   "a heredoc ends with an extra newline for the parser",
			ranges: []hcl.Range{lineRange(8, 10)},
			want: &HclBytes{
				Hcl:   []byte("    bad         = <<EOT\none\nEOT\n\n"),
				Range: hclhelpers.NewRange(hcl.Range{Filename: "c.tpc", Start: hcl.Pos{Line: 8, Column: 1, Byte: 133}, End: hcl.Pos{Line: 10, Column: 4, Byte: 164}}),
			},
		},
		{
			name:   "a range outside the file is skipped",
			ranges: []hcl.Range{lineRange(5, 5), lineRange(99, 99), lineRange(0, 0)},
			want: &HclBytes{
				Hcl:   []byte("    paths       = [\"a\"]\n"),
				Range: hclhelpers.NewRange(hcl.Range{Filename: "c.tpc", Start: hcl.Pos{Line: 5, Column: 1, Byte: 71}, End: hcl.Pos{Line: 5, Column: 24, Byte: 94}}),
			},
		},
		{
			name:   "no range in the file is no hcl",
			ranges: []hcl.Range{lineRange(99, 99)},
			want:   &HclBytes{Hcl: []byte{}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := HclBytesForLineRanges([]byte(hclBytesTestSource), tt.ranges)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("HclBytesForLineRanges() = \n%q %s, want \n%q %s", got.Hcl, got.Range, tt.want.Hcl, tt.want.Range)
			}
		})
	}
}

// the hcl is parsed from its range's start, so every attribute must be found where it is in the file
func TestHclBytesForLineRanges_ParsedPositionsMatchTheFile(t *testing.T) {
	// a comment, a blank line and a heredoc between the attributes must not move any of them
	got := HclBytesForLineRanges([]byte(hclBytesTestSource), []hcl.Range{lineRange(8, 10), lineRange(5, 5), lineRange(11, 13)})

	file, diags := hclsyntax.ParseConfig(got.Hcl, "c.tpc", got.Range.Start.HclPos())
	if diags.HasErrors() {
		t.Fatalf("failed to parse the extracted hcl: %s", diags)
	}
	body := file.Body.(*hclsyntax.Body)
	for name, wantLine := range map[string]int{"paths": 5, "bad": 8} {
		a := body.Attributes[name]
		if a == nil {
			t.Errorf("%s was not found", name)
			continue
		}
		if a.NameRange.Start.Line != wantLine || a.NameRange.Start.Column != 5 {
			t.Errorf("%s is at line %d column %d, want line %d column 5", name, a.NameRange.Start.Line, a.NameRange.Start.Column, wantLine)
		}
	}
	if len(body.Blocks) != 1 || body.Blocks[0].TypeRange.Start.Line != 11 {
		t.Errorf("extra block is not at line 11: %+v", body.Blocks)
	}
}

// attributeRange parses the source and returns the range of the first attribute with the name, as the loader sees it
func attributeRange(t *testing.T, source []byte, name string) hcl.Range {
	t.Helper()
	file, diags := hclsyntax.ParseConfig(source, "c.tpc", hcl.InitialPos)
	if diags.HasErrors() {
		t.Fatalf("failed to parse the source: %s", diags)
	}
	var found *hclsyntax.Attribute
	for _, block := range file.Body.(*hclsyntax.Body).Blocks {
		if a, ok := block.Body.Attributes[name]; ok {
			found = a
			break
		}
	}
	if found == nil {
		t.Fatalf("no attribute %s in the source", name)
	}
	return found.Range()
}

// the block on a line is not part of the field: the plugin cannot parse it as one
func TestHclBytesForLineRanges_OneLineBlock(t *testing.T) {
	source := []byte("connection \"aws\" \"dev\" { profile = \"dev\" }\n" +
		"connection \"aws\" \"x\" { fmt = \"x\" } # comment\n" +
		"connection \"aws\" \"x\\tab\" {\tpat = \"a%%{DATA:b}\"\t}\n" +
		"connection \"aws\" \"de\u0301v\" { accent = \"dev\" }\n" +
		"connection \"aws\" \"emoji\" { /* \U0001F44D\U0001F3FD */ emoji = \"dev\" }\n" +
		"connection \"aws\" \"many\" { many = [\n  \"a\",\n  \"b\",\n] }\n")
	tests := []struct {
		name string
		attr string
		want string
	}{
		{name: "the opening and closing are dropped, the field keeps its column", attr: "profile", want: strings.Repeat(" ", 25) + "profile = \"dev\"\n"},
		{name: "a comment after the closing is dropped", attr: "fmt", want: strings.Repeat(" ", 23) + "fmt = \"x\"\n"},
		{name: "tabs and an escaped value with braces", attr: "pat", want: strings.Repeat(" ", 27) + "pat = \"a%%{DATA:b}\"\n"},
		{name: "a character of more than one rune before the field", attr: "accent", want: strings.Repeat(" ", 25) + "accent = \"dev\"\n"},
		{name: "an emoji before the field", attr: "emoji", want: strings.Repeat(" ", 35) + "emoji = \"dev\"\n"},
		{name: "a value of several lines", attr: "many", want: strings.Repeat(" ", 26) + "many = [\n  \"a\",\n  \"b\",\n]\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := HclBytesForLineRanges(source, []hcl.Range{attributeRange(t, source, tt.attr)})
			// a field takes the lines it is on, so the first lines before it are blank
			gotHcl := strings.TrimLeft(string(got.Hcl), "\n")
			if gotHcl != tt.want {
				t.Errorf("hcl = %q, want %q", gotHcl, tt.want)
			}
			// what the plugin parses is the field alone
			file, diags := hclsyntax.ParseConfig(got.Hcl, "c.tpc", got.Range.Start.HclPos())
			if diags.HasErrors() {
				t.Fatalf("the plugin could not parse the hcl: %s", diags)
			}
			body := file.Body.(*hclsyntax.Body)
			if len(body.Blocks) != 0 || len(body.Attributes) != 1 || body.Attributes[tt.attr] == nil {
				t.Errorf("the plugin reads %d attributes and %d blocks, want only %s", len(body.Attributes), len(body.Blocks), tt.attr)
			}
		})
	}
}
