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
// so the HCL can be passed to a plugin to parse. The ranges are those of the parsed file, so sourceHcl must be
// the data it was parsed from.
//
// The plugin parses the bytes as if they started at Range.Start, and reports a problem (for example an unknown field)
// at the position it finds in them. So each line keeps the line number it has in the file: a line which is not
// covered by a range, between two which are, is blank, and the ranges may be given in any order.
// Range.Start is the start of the first line, so a column is the file's column too.
//
// We take full lines so that a multi-line value (a heredoc, say) is kept whole. The exception is a range which shares
// its first or last line with the opening or closing of a block written on one line
// (`connection "aws" "dev" { profile = "dev" }`): the plugin cannot parse those as a field, so only the range's part
// of the line is kept.
func HclBytesForLineRanges(sourceHcl []byte, ranges []hcl.Range) *HclBytes {
	lines := strings.Split(string(sourceHcl), "\n")
	// the byte offset each line starts at
	lineStarts := make([]int, len(lines))
	for i := 1; i < len(lines); i++ {
		lineStarts[i] = lineStarts[i-1] + len(lines[i-1]) + 1
	}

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
			if _, ok := keep[l]; !ok {
				keep[l] = lines[l-1]
			}
		}
		keep[r.Start.Line], keep[end] = withoutBlockEdges(keep[r.Start.Line], lineStarts[r.Start.Line-1], keep[end], lineStarts[end-1], r)
		if first == 0 || r.Start.Line < first {
			first = r.Start.Line
			filename = r.Filename
		}
		last = max(last, end)
	}
	if first == 0 {
		return &HclBytes{Hcl: []byte{}}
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
			Start:    hcl.Pos{Line: first, Column: 1, Byte: lineStarts[first-1]},
			End:      hcl.Pos{Line: last, Column: utf8.RuneCountInString(lastLine) + 1, Byte: lineStarts[last-1] + len(lastLine)},
		}),
	}
}

// withoutBlockEdges returns the first and last line of a range (the same line, when it is on one), each starting at the
// given byte offset, without the opening of a block which is before the range on its first line (blanked, so the
// range keeps its column), or the closing brace of one which is after it on its last line.
// A line the range shares with nothing else is returned as it is.
func withoutBlockEdges(first string, firstStart int, last string, lastStart int, r hcl.Range) (string, string) {
	// the last line first: when it is the first too, the offsets of the first are then still those of the line
	if end := r.End.Byte - lastStart; end >= 0 && end <= len(last) && strings.HasPrefix(strings.TrimSpace(last[end:]), "}") {
		last = last[:end]
		if r.Start.Line == r.End.Line {
			first = last
		}
	}
	if start := r.Start.Byte - firstStart; start > 0 && start <= len(first) && strings.TrimSpace(first[:start]) != "" {
		first = strings.Repeat(" ", r.Start.Column-1) + first[start:]
		if r.Start.Line == r.End.Line {
			last = first
		}
	}
	return first, last
}
