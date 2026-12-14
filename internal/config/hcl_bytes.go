package config

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/hashicorp/hcl/v2"
	"github.com/turbot/pipe-fittings/v2/hclhelpers"
)

type HclBytes struct {
	Hcl   []byte           `cty:"hcl"`
	Range hclhelpers.Range `cty:"range"`
}

// string
func (h *HclBytes) String() string {
	return fmt.Sprintf("HclBytes{Hcl: %s, Range: %s}", h.Hcl, h.Range)
}

// HclBytesForLineRanges extracts the full lines covered by the given ranges from a source HCL byte buffer,
// so the HCL can be passed to a plugin to parse.
//
// The plugin parses the bytes as if they started at Range.Start, and reports a problem (for example an unknown field)
// at the position it finds in them. So each line keeps the line number it has in the file: a line which is not
// covered by a range, between two which are, is blank, and the ranges may be given in any order.
// Range.Start is the start of the first line, so a column is the file's column too.
//
// We take full lines, rather than the bytes of a range, in case an attribute value was a grok() function call,
// meaning it has been escaped, so the byte range does not match the raw hcl file data. The exception is a range
// inside a block written on one line (`connection "aws" "dev" { profile = "dev" }`): its line holds the block's own
// opening and closing, which the plugin cannot parse as a field, so only the range's part of the line is kept.
func HclBytesForLineRanges(sourceHcl []byte, ranges []hcl.Range) *HclBytes {
	lines := strings.Split(string(sourceHcl), "\n")

	// the lines to keep, and the file the first of them is in
	keep := make(map[int]string)
	var filename string
	first, last := 0, 0
	for _, r := range ranges {
		// skip a range which is not in the file
		if r.Start.Line < 1 || r.Start.Line > len(lines) || r.End.Line < r.Start.Line {
			continue
		}
		end := min(r.End.Line, len(lines))
		for l := r.Start.Line; l <= end; l++ {
			keep[l] = lines[l-1]
		}
		if r.Start.Line == r.End.Line {
			keep[r.Start.Line] = withoutOneLineBlock(lines[r.Start.Line-1], r)
		}
		if first == 0 || r.Start.Line < first {
			first = r.Start.Line
			filename = r.Filename
		}
		last = max(last, end)
	}
	if first == 0 {
		return &HclBytes{Hcl: []byte{}}
	}

	// the byte offset of the start of the first line, and of the last line
	firstByte := 0
	for _, line := range lines[:first-1] {
		firstByte += len(line) + 1
	}
	lastByte := firstByte
	for _, line := range lines[first-1 : last-1] {
		lastByte += len(line) + 1
	}

	kept := make([]string, 0, last-first+1)
	for l := first; l <= last; l++ {
		if line, ok := keep[l]; ok {
			kept = append(kept, line)
		} else {
			kept = append(kept, "")
		}
	}
	// ensure a trailing newline
	hclForRange := []byte(strings.Join(kept, "\n") + "\n")

	// TACTICAL FIX: If the HCL snippet ends with "EOT", add an extra newline to prevent parser errors.
	if strings.HasSuffix(strings.TrimSpace(string(hclForRange)), "EOT") {
		hclForRange = append(hclForRange, '\n')
	}

	lastLine := lines[last-1]
	return &HclBytes{
		Hcl: hclForRange,
		Range: hclhelpers.NewRange(hcl.Range{
			Filename: filename,
			Start:    hcl.Pos{Line: first, Column: 1, Byte: firstByte},
			End:      hcl.Pos{Line: last, Column: utf8.RuneCountInString(lastLine) + 1, Byte: lastByte + len(lastLine)},
		}),
	}
}

// withoutOneLineBlock returns the line of a range which is within a block written on one line, without the
// block's opening before the range (blanked, so the range keeps its column) and its closing brace after it.
// Any other line is returned as it is.
func withoutOneLineBlock(line string, r hcl.Range) string {
	runes := []rune(line)
	start := r.Start.Column - 1
	if start <= 0 || start > len(runes) || strings.TrimSpace(string(runes[:start])) == "" {
		// the line begins with the range: it is not in a block on one line
		return line
	}
	body := runes[start:]
	// the closing brace follows the range. The range's end column is the one the parser saw: if its value was
	// escaped it may be past the end of the raw line, so then look for the brace at the end of the line instead
	if end := r.End.Column - 1; end >= start && end <= len(runes) && strings.HasPrefix(strings.TrimSpace(string(runes[end:])), "}") {
		body = runes[start:end]
	} else if withoutBrace := []rune(strings.TrimRight(strings.TrimSuffix(strings.TrimRight(line, " \t\r"), "}"), " \t")); end > len(runes) && len(withoutBrace) >= start {
		body = withoutBrace[start:]
	}
	return strings.Repeat(" ", start) + string(body)
}
