package main

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func writeBenchReport(w io.Writer, summaries []benchSummary, brief bool, htmlPath, rawPath string) {
	if brief {
		writeBenchBrief(w, summaries)
		return
	}

	maxLead := 1.0
	for i := range summaries {
		if summaries[i].MedianLeadMs > maxLead {
			maxLead = summaries[i].MedianLeadMs
		}
	}

	fmt.Fprintln(w, "╭──────────────────────────────────────────────────────────────────────────────╮")
	fmt.Fprintf(w, "│  %-42s %31s  │\n", "OPTIMUM FEED BENCHMARK", "same-host race")
	fmt.Fprintln(w, "╰──────────────────────────────────────────────────────────────────────────────╯")
	fmt.Fprintln(w)
	fmt.Fprintf(w, "  %-24s %-22s %9s %7s %8s\n", "feed", "median lead vs public", "lead", "first", ">1s late")
	fmt.Fprintln(w, "  ────────────────────────────────────────────────────────────────────────────")

	for i := range summaries {
		s := &summaries[i]
		name := fmt.Sprintf("%s (%s)", s.Label, s.Metro)
		if len(name) > 24 {
			name = name[:24]
		}
		if s.Matched == 0 {
			fmt.Fprintf(w, "  %-24s %-22s %9s %7s %8s\n", name, "(no matched events)", "–", "–", "–")
			continue
		}
		bar := renderBar(math.Max(0, s.MedianLeadMs), maxLead, 22)
		fmt.Fprintf(w, "  %-24s %s %+7.1fms %6.1f%% %7.1f%%\n",
			name, bar, s.MedianLeadMs, s.FirstPct, s.OptimumLatePct)
		fmt.Fprintf(w, "    %d matched · p05 %+.1fms · p95 %+.1fms · %s · ◂ later  0  earlier ▸\n",
			s.Matched, s.P05LeadMs, s.P95LeadMs, s.Sparkline)
	}

	fmt.Fprintln(w)
	for i := range summaries {
		writeBenchVerdict(w, &summaries[i])
	}

	if htmlPath != "" || rawPath != "" {
		fmt.Fprintln(w)
		if htmlPath != "" {
			fmt.Fprintf(w, "  Full report   %s\n", htmlPath)
		}
		if rawPath != "" {
			fmt.Fprintf(w, "  Raw data      %s\n", rawPath)
		}
	}
}

func writeBenchVerdict(w io.Writer, s *benchSummary) {
	if s.Matched == 0 {
		fmt.Fprintf(w, "  !  %s (%s): 0 matched events (optimum=%d public=%d)\n",
			s.Label, s.Metro, s.OptimumTotal, s.PublicTotal)
		return
	}
	if s.MedianLeadMs >= 0 {
		fmt.Fprintf(w, "  ✓  %s (%s): Optimum led public by %+.1f ms median (%.1f%% first, %d matched)\n",
			s.Label, s.Metro, s.MedianLeadMs, s.FirstPct, s.Matched)
	} else {
		fmt.Fprintf(w, "  !  %s (%s): public led Optimum by %.1f ms median (%.1f%% first, %d matched)\n",
			s.Label, s.Metro, -s.MedianLeadMs, s.FirstPct, s.Matched)
	}
	if s.Feed == feedRH && s.OptimumTotal > 0 && s.PublicTotal < s.OptimumTotal {
		missedPct := 100 * float64(s.OptimumTotal-s.PublicTotal) / float64(s.OptimumTotal)
		if missedPct >= 5 {
			fmt.Fprintf(w, "  !  Official Robinhood feed saw %.0f%% fewer blocks than Optimum (%d vs %d)\n",
				missedPct, s.PublicTotal, s.OptimumTotal)
		}
	}
	if s.OptimumLag > 0 {
		fmt.Fprintf(w, "  !  %s (%s): %d lag notice(s) received from Optimum\n", s.Label, s.Metro, s.OptimumLag)
	}
}

func writeBenchBrief(w io.Writer, summaries []benchSummary) {
	for i := range summaries {
		s := &summaries[i]
		if s.Matched == 0 {
			fmt.Fprintf(w, "%-10s %-3s no matched events (optimum=%d public=%d)\n",
				s.Feed, s.Metro, s.OptimumTotal, s.PublicTotal)
			continue
		}
		fmt.Fprintf(w, "%-10s %-3s %+7.1f ms median  (%.1f%% first, p95 %+.1f ms, %d matched)\n",
			s.Feed, s.Metro, s.MedianLeadMs, s.FirstPct, s.P95LeadMs, s.Matched)
	}
}

func writeBenchRaw(path string, summaries []benchSummary) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	var out io.Writer = f
	var gz *gzip.Writer
	if strings.HasSuffix(path, ".gz") {
		gz = gzip.NewWriter(f)
		out = gz
	}
	enc := json.NewEncoder(out)
	for i := range summaries {
		samples := summaries[i].Samples
		for j := range samples {
			if err := enc.Encode(samples[j]); err != nil {
				return err
			}
		}
	}
	if gz != nil {
		if err := gz.Close(); err != nil {
			return err
		}
	}
	return f.Close()
}

var benchHTMLTmpl = template.Must(template.New("report").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Optimum Feed Benchmark</title>
<style>
  body { margin: 0; padding: 32px 20px; background: #0d1016; color: #e6edf3; font: 14px/1.55 ui-sans-serif, system-ui, -apple-system, sans-serif; }
  main { max-width: 880px; margin: 0 auto; }
  h1 { font-size: 22px; margin: 0 0 6px; }
  p.sub { color: #8b949e; margin: 0 0 24px; }
  table { width: 100%; border-collapse: collapse; background: #141923; border: 1px solid #262e3d; border-radius: 10px; overflow: hidden; }
  th, td { padding: 12px 14px; text-align: left; border-bottom: 1px solid #262e3d; }
  th { font-size: 12px; text-transform: uppercase; letter-spacing: .04em; color: #8b949e; }
  td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
  .lead { color: #b97cff; font-weight: 600; }
  code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }
</style>
</head>
<body>
<main>
  <h1>Optimum Feed Benchmark</h1>
  <p class="sub">Generated {{.GeneratedAt}} · Same-host comparison (positive lead means Optimum arrived before the public feed).</p>
  <table>
    <thead>
      <tr>
        <th>Feed</th>
        <th>Metro</th>
        <th class="num">Matched</th>
        <th class="num">Median lead</th>
        <th class="num">p05</th>
        <th class="num">p95</th>
        <th class="num">First</th>
        <th>Distribution</th>
      </tr>
    </thead>
    <tbody>
    {{- range .Summaries}}
      <tr>
        <td>{{.Label}}</td>
        <td><code>{{.Metro}}</code></td>
        <td class="num">{{.Matched}}</td>
        <td class="num lead">{{printf "%+.1f ms" .MedianLeadMs}}</td>
        <td class="num">{{printf "%+.1f ms" .P05LeadMs}}</td>
        <td class="num">{{printf "%+.1f ms" .P95LeadMs}}</td>
        <td class="num">{{printf "%.1f%%" .FirstPct}}</td>
        <td><code>{{.Sparkline}}</code></td>
      </tr>
    {{- end}}
    </tbody>
  </table>
</main>
</body>
</html>
`))

func writeBenchHTML(path string, summaries []benchSummary) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	data := struct {
		GeneratedAt string
		Summaries   []benchSummary
	}{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Summaries:   summaries,
	}
	if err := benchHTMLTmpl.Execute(f, data); err != nil {
		return err
	}
	return f.Close()
}
