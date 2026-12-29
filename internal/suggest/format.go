package suggest

import (
	"fmt"
	"sort"
	"strings"
	"text/tabwriter"
)

// SummaryTable formats the suggested event mappings as a human-readable table.
func (r *Result) SummaryTable() string {
	var buf strings.Builder
	fmt.Fprintf(&buf, "Service: %s (%d suggested, %d skipped)\n", r.Service, len(r.Suggestions), len(r.Skipped))
	if len(r.Suggestions) > 0 {
		tw := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "METHOD\tPATH\tOPERATION\tON\tTOPIC\tEVENT TYPE\tKEY\tFIELDS\tSOURCE")
		for _, s := range r.Suggestions {
			opLabel := s.OperationID
			if s.GeneratedOperationID {
				opLabel += " (new)"
			}
			var fieldNames []string
			if len(s.Fields) > 0 {
				for _, f := range s.Fields {
					fieldNames = append(fieldNames, f.Name)
				}
			} else {
				for k := range s.Value {
					fieldNames = append(fieldNames, k)
				}
				sort.Strings(fieldNames)
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\n",
				s.Method, s.Path, opLabel, s.On, s.Topic, s.Type, s.Key,
				strings.Join(fieldNames, ","), s.Source)
		}
		_ = tw.Flush()
	}
	return buf.String()
}

// Diff returns a unified diff between original and r.YAML. It returns "" when
// the normalized YAML texts are identical.
func (r *Result) Diff(original []byte, filename string) string {
	if filename == "" {
		filename = r.Service + ".openapi.yaml"
	}
	aLines := splitLines(string(original))
	bLines := splitLines(string(r.YAML))
	ops := diffLines(aLines, bLines)

	hasChange := false
	for _, op := range ops {
		if op.kind != '=' {
			hasChange = true
			break
		}
	}
	if !hasChange {
		return ""
	}

	var buf strings.Builder
	fmt.Fprintf(&buf, "--- a/%s\n+++ b/%s\n", filename, filename)

	const contextLines = 3
	n := len(ops)
	i := 0
	for i < n {
		if ops[i].kind == '=' {
			i++
			continue
		}
		start := max(i-contextLines, 0)
		end := i
		for end < n {
			if ops[end].kind != '=' {
				end++
				continue
			}
			// Peek ahead: merge nearby hunks within 2*contextLines.
			nextChange := end
			for nextChange < n && ops[nextChange].kind == '=' && nextChange-end <= 2*contextLines {
				nextChange++
			}
			if nextChange < n && ops[nextChange].kind != '=' && nextChange-end <= 2*contextLines {
				end = nextChange + 1
				continue
			}
			break
		}
		hunkEnd := min(end+contextLines, n)

		aStart, aCount := ops[start].aIdx+1, 0
		bStart, bCount := ops[start].bIdx+1, 0
		for k := start; k < hunkEnd; k++ {
			switch ops[k].kind {
			case '=':
				aCount++
				bCount++
			case '-':
				aCount++
			case '+':
				bCount++
			}
		}
		fmt.Fprintf(&buf, "@@ -%d,%d +%d,%d @@\n", aStart, aCount, bStart, bCount)
		for k := start; k < hunkEnd; k++ {
			prefix := ops[k].kind
			if prefix == '=' {
				prefix = ' '
			}
			fmt.Fprintf(&buf, "%c%s\n", prefix, ops[k].text)
		}
		i = hunkEnd
	}
	return buf.String()
}

type editOp struct {
	kind byte // '=', '-', '+'
	text string
	aIdx int
	bIdx int
}

func splitLines(s string) []string {
	s = strings.TrimSuffix(s, "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func diffLines(a, b []string) []editOp {
	m, n := len(a), len(b)
	// Trim common prefix and suffix to keep the LCS table small even on 200-endpoint specs.
	prefix := 0
	for prefix < m && prefix < n && a[prefix] == b[prefix] {
		prefix++
	}
	aEnd, bEnd := m, n
	for aEnd > prefix && bEnd > prefix && a[aEnd-1] == b[bEnd-1] {
		aEnd--
		bEnd--
	}

	var out []editOp
	for i := 0; i < prefix; i++ {
		out = append(out, editOp{kind: '=', text: a[i], aIdx: i, bIdx: i})
	}

	am, bn := aEnd-prefix, bEnd-prefix
	dp := make([][]int, am+1)
	for i := range dp {
		dp[i] = make([]int, bn+1)
	}
	for i := am - 1; i >= 0; i-- {
		for j := bn - 1; j >= 0; j-- {
			if a[prefix+i] == b[prefix+j] {
				dp[i][j] = dp[i+1][j+1] + 1
			} else {
				dp[i][j] = max(dp[i+1][j], dp[i][j+1])
			}
		}
	}
	i, j := 0, 0
	for i < am || j < bn {
		switch {
		case i < am && j < bn && a[prefix+i] == b[prefix+j]:
			out = append(out, editOp{kind: '=', text: a[prefix+i], aIdx: prefix + i, bIdx: prefix + j})
			i++
			j++
		case j < bn && (i == am || dp[i][j+1] >= dp[i+1][j]):
			out = append(out, editOp{kind: '+', text: b[prefix+j], aIdx: prefix + i, bIdx: prefix + j})
			j++
		default:
			out = append(out, editOp{kind: '-', text: a[prefix+i], aIdx: prefix + i, bIdx: prefix + j})
			i++
		}
	}

	for k := 0; aEnd+k < m; k++ {
		out = append(out, editOp{kind: '=', text: a[aEnd+k], aIdx: aEnd + k, bIdx: bEnd + k})
	}
	return out
}
