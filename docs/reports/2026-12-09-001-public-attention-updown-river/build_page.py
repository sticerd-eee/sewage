"""Build the restructured self-contained HTML report for public attention extensions:
  - Idea 1: Upstream vs. downstream overflows (50/100/250/500/1000m + inverse river distance)
  - Idea 2: Near river vs. far from river (inland rivers only, 6 bands x 4 CSO splits, full 2D FE)

Reads per-slice estimate JSONs from results/ and main-slide near-far benchmarks from
../2026-12-02-001-public-attention-fe-specifications/results/.
Writes: ../2026-12-09-001-public-attention-updown-river.html
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESULTS_DIR = HERE / "results"
OUT_HTML = HERE.parent / f"{HERE.name}.html"
BENCH_DIR = HERE.parent / "2026-12-02-001-public-attention-fe-specifications" / "results"


def load_slices(prefix):
    did, es = [], []
    if not RESULTS_DIR.exists():
        return did, es
    for path in sorted(RESULTS_DIR.glob(f"{prefix}*.json")):
        obj = json.loads(path.read_text(encoding="utf-8"))
        did.extend(obj.get("did", []))
        es.extend(obj.get("event_study", []))
    return did, es


def load_slide_benchmarks():
    """Extract main-slide near-far (0-500m vs 1-2km) Conley estimates for every FE cell."""
    out = []
    if not BENCH_DIR.exists():
        return out
    mapping = [
        ("cross_sales.json", "across", "Sales"),
        ("cross_rentals.json", "across", "Rentals"),
        ("repeat_sales.json", "within", "Sales"),
        ("repeat_rentals.json", "within", "Rentals"),
    ]
    for fn, design, market in mapping:
        p = BENCH_DIR / fn
        if not p.exists():
            continue
        for r in json.loads(p.read_text(encoding="utf-8")):
            if design == "across" and not r.get("controls", True):
                continue
            out.append({
                "design": design,
                "market": market,
                "trend": bool(r["trend"]),
                "location": r["location"],
                "time": r["time"],
                "estimate": r["coef"],
                "std_error": r["se_conley"],
                "p_value": r["p_conley"],
                "nobs": r["n"],
            })
    return out


idea1_did, idea1_es = load_slices("idea1_")
idea2_did, idea2_es = load_slices("idea2_")
benchmarks = load_slide_benchmarks()

bundle = {
    "idea1_did": idea1_did,
    "idea1_es": idea1_es,
    "idea2_did": idea2_did,
    "idea2_es": idea2_es,
    "benchmarks": benchmarks,
}

data_json = json.dumps(bundle, separators=(",", ":"))

html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Public attention extensions: upstream vs. downstream &amp; distance to river</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/katex@0.16.11/dist/katex.min.css">
<script defer src="https://cdn.jsdelivr.net/npm/katex@0.16.11/dist/katex.min.js"></script>
<script defer src="https://cdn.jsdelivr.net/npm/katex@0.16.11/dist/contrib/auto-render.min.js" onload="renderMathInElement(document.body, {{delimiters: [{{left: '$$', right: '$$', display: true}}, {{left: '\\\\(', right: '\\\\)', display: false}}]}})"></script>
<style>
:root {{
  --ink: #1d1f23; --muted: #6b7078; --faint: #9aa0a8; --rule: #e3e5e8;
  --bg: #ffffff; --surface: #f8f9fb; --hover: #f3f5f8;
  --accent: #2f5d8a; --orange: #c96a1b; --teal: #1e7c6d; --bench: #6b7078;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0; background: var(--bg); color: var(--ink);
  font: 13.5px/1.48 -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
  font-variant-numeric: tabular-nums;
}}
main {{ max-width: 1280px; margin: 0 auto; padding: 36px 24px 80px; }}
h1 {{ font-size: 23px; font-weight: 600; letter-spacing: -0.015em; margin: 0 0 4px; }}
.subtitle {{ color: var(--muted); margin: 0 0 22px; font-size: 13.5px; }}
h2 {{ font-size: 17.5px; font-weight: 600; margin: 36px 0 12px; }}
h3 {{ font-size: 14.5px; font-weight: 600; margin: 28px 0 10px; }}
.section-head {{
  display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between;
  gap: 8px; margin: 36px 0 12px; padding-top: 14px; border-top: 1px solid var(--rule);
}}
.section-head.first {{ margin-top: 20px; border-top: 0; padding-top: 0; }}
.section-head h2 {{ margin: 0; }}

/* Sticky top bar */
.sticky-nav {{
  position: sticky; top: 0; z-index: 30;
  background: rgba(255, 255, 255, 0.96); backdrop-filter: blur(6px);
  border-top: 1px solid var(--rule); border-bottom: 1px solid var(--rule);
  margin: 20px -24px 24px; padding: 10px 24px;
  display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px 20px;
}}
.tab-group {{ display: inline-flex; gap: 6px; }}
.tab-btn {{
  font: inherit; font-weight: 600; font-size: 13px;
  border: 1px solid var(--rule); border-radius: 6px;
  background: var(--surface); color: var(--muted);
  padding: 6px 14px; cursor: pointer;
}}
.tab-btn.on {{ background: var(--ink); color: #fff; border-color: var(--ink); }}
.tab-btn:hover:not(.on) {{ background: var(--hover); color: var(--ink); }}
.jump-links {{ display: inline-flex; gap: 14px; font-size: 12.5px; }}
.jump-links a {{ color: var(--accent); text-decoration: none; font-weight: 500; }}
.jump-links a:hover {{ text-decoration: underline; }}

.global-controls {{ display: inline-flex; flex-wrap: wrap; align-items: center; gap: 10px; font-size: 12.5px; color: var(--muted); }}

.bar {{
  display: flex; flex-wrap: wrap; align-items: center; gap: 12px 18px;
  margin: 0 0 16px; color: var(--muted); font-size: 12.5px;
}}
.toggle {{ display: inline-flex; border: 1px solid var(--rule); border-radius: 6px; overflow: hidden; background: #fff; }}
.toggle button {{
  font: inherit; border: 0; background: none; padding: 4.5px 10px;
  color: var(--muted); cursor: pointer; white-space: nowrap;
}}
.toggle button.on {{ background: var(--ink); color: #fff; }}
.toggle button:hover:not(.on):not(:disabled) {{ background: var(--hover); color: var(--ink); }}
.toggle button:disabled {{ opacity: 0.35; cursor: not-allowed; }}

.tab-panel {{ display: none; }}
.tab-panel.on {{ display: block; }}

/* Collapsible specification box */
details.spec-box {{
  background: var(--surface); border: 1px solid var(--rule); border-radius: 6px;
  padding: 10px 14px; margin: 0 0 18px; max-width: 1040px;
}}
details.spec-box summary {{
  cursor: pointer; font-weight: 600; font-size: 13px; color: var(--accent);
  list-style: none; display: flex; align-items: center; gap: 6px;
}}
details.spec-box summary::before {{ content: "▸"; font-size: 11px; transition: transform 0.15s; }}
details.spec-box[open] summary::before {{ transform: rotate(90deg); }}
details.spec-box .spec-body {{ margin-top: 12px; font-size: 13px; }}
details.spec-box .katex-display {{ margin: 6px 0 10px; font-size: 1.0em; }}
details.spec-box ul {{ margin: 4px 0 0; padding-left: 18px; }}
details.spec-box li {{ margin: 0 0 3px; }}

/* Layout cards */
.two-col {{ display: grid; grid-template-columns: 1fr 1fr; gap: 24px; margin: 0 0 22px; }}
@media (max-width: 980px) {{ .two-col {{ grid-template-columns: 1fr; }} }}
.card {{ border: 1px solid var(--rule); border-radius: 6px; padding: 14px 16px; background: #fff; }}
.card-title {{
  font-weight: 600; font-size: 13px; margin: 0 0 8px; color: var(--ink);
  display: flex; justify-content: space-between; align-items: baseline; gap: 8px; flex-wrap: wrap;
}}
.card-sub {{ font-weight: 400; font-size: 11.5px; color: var(--muted); }}
.legend {{ display: flex; flex-wrap: wrap; gap: 16px; font-size: 12px; color: var(--muted); margin: 0 0 10px; align-items: center; }}
.legend span {{ display: inline-flex; align-items: center; gap: 6px; }}
.swatch {{ width: 9px; height: 9px; border-radius: 50%; display: inline-block; }}
.dash-swatch {{ width: 16px; height: 0; border-top: 1.5px dashed var(--bench); display: inline-block; }}
svg {{ display: block; width: 100%; height: auto; }}

/* Tables (repo-standard monochrome style) */
.table-wrap {{ overflow-x: auto; margin: 0 0 22px; }}
table {{ border-collapse: collapse; width: 100%; font-size: 12.5px; }}
caption {{ text-align: left; font-weight: 600; font-size: 13.5px; padding: 0 0 8px; color: var(--ink); }}
thead th {{
  font-weight: 500; color: var(--muted); font-size: 11.5px; text-align: center;
  padding: 6px 6px; border-bottom: 1px solid var(--ink); white-space: nowrap;
}}
thead th.left {{ text-align: left; }}
thead tr.group th {{ border-bottom: 1px solid var(--rule); color: var(--ink); font-weight: 600; font-size: 12px; }}
tbody th {{
  text-align: left; font-weight: 400; color: var(--ink);
  padding: 6.5px 8px 6.5px 2px; white-space: nowrap; font-size: 12.5px;
}}
tbody td {{ text-align: center; padding: 6px 5px; vertical-align: middle; }}
tbody tr {{ border-bottom: 1px solid var(--rule); }}
tbody tr.sep > * {{ padding-top: 12px; border-top: 1.5px solid #8a9099; }}
tbody tr.panel-row td {{
  text-align: left; font-weight: 600; font-size: 12px; color: var(--accent);
  background: var(--surface); padding: 6px 8px; border-top: 1.5px solid #c5cad2;
}}
tbody tr.bench-row {{ background: #f6f8fb; }}
tbody tr.bench-row th {{ font-weight: 600; color: var(--accent); }}
td .c {{ display: block; color: var(--ink); }}
td .s {{ display: block; color: var(--muted); font-size: 11.5px; }}
td .m {{ display: block; color: var(--faint); font-size: 10.5px; }}
td.na {{ color: var(--faint); }}

/* 2D FE Grid specific styling (matched to 2026-11-16 & 2026-12-02) */
.grids {{ display: grid; grid-template-columns: 1fr 1fr; gap: 34px; margin: 0 0 18px; }}
@media (max-width: 980px) {{ .grids {{ grid-template-columns: 1fr; }} }}
.grid td.hl, .grid td.hl.head {{ background: var(--hover); }}
.grid td.head {{ box-shadow: inset 0 0 0 1.5px var(--accent); border-radius: 3px; }}
.grid td:not(.na) {{ cursor: default; }}
.key {{ display: inline-flex; align-items: center; gap: 6px; font-size: 12px; color: var(--muted); }}
.key i {{ width: 13px; height: 9px; border: 1.5px solid var(--accent); border-radius: 2px; display: inline-block; }}

.notes {{ color: var(--muted); font-size: 12px; margin: 6px 0 18px; max-width: 1040px; }}
.notes p {{ margin: 0 0 5px; }}
.pill {{
  display: inline-block; background: var(--surface); border: 1px solid var(--rule);
  border-radius: 10px; padding: 1px 8px; font-size: 11px; color: var(--muted);
}}
</style>
</head>
<body>
<main>

<h1>Public Attention Extensions: Upstream vs. Downstream &amp; Distance to River</h1>
<p class="subtitle">2014–2024 sales &amp; 2014–2023 rentals &middot; OS Open Rivers <code>inlandRiver</code> links only &middot; 1 km Conley standard errors &middot; 2D location &times; time FE grids</p>

<!-- EXECUTIVE SNAPSHOT TABLE -->
<div class="table-wrap">
  <table id="exec-snapshot"></table>
</div>
<p class="notes">Snapshot compares preferred LSOA fixed-effect estimates (Across: LSOA + District &times; year + calendar quarter; Within: Property + LSOA &times; year + calendar quarter) against the main-slide near–far benchmark (0–500 m vs. 1–2 km from nearest CSO, 2014–2024/2023 across-property and 2014–2024 / 2014–2023 within-property). Toggle <strong>Linear trend</strong> below to inspect sensitivity across the entire page. *** p&lt;0.01, ** p&lt;0.05, * p&lt;0.1.</p>

<!-- STICKY TAB + GLOBAL CONTROL BAR -->
<nav class="sticky-nav" aria-label="Primary sections and global controls">
  <div class="tab-group" role="tablist">
    <button type="button" class="tab-btn on" data-tab="idea1" role="tab" aria-selected="true">1. Upstream vs. Downstream</button>
    <button type="button" class="tab-btn" data-tab="idea2" role="tab" aria-selected="false">2. Near vs. Far from River</button>
  </div>
  <div class="jump-links" id="jump-links">
    <a href="#i1-headline">Headline &amp; Decay</a>
    <a href="#i1-idw">Inverse Distance</a>
    <a href="#i1-es">Event Studies</a>
    <a href="#i1-fe">2D FE Grid</a>
  </div>
  <div class="global-controls">
    <span>Linear trend</span>
    <span class="toggle" data-group="trend">
      <button type="button" data-val="true" class="on">Included</button>
      <button type="button" data-val="false">Excluded</button>
    </span>
  </div>
</nav>

<!-- ====================================================================== -->
<!-- TAB 1: IDEA 1 — UPSTREAM VS DOWNSTREAM                                 -->
<!-- ====================================================================== -->
<div class="tab-panel on" id="panel-idea1">

  <div class="section-head first" id="i1-headline">
    <h2>1a. Headline Results: Binary Upstream vs. Downstream Decay (50 m &rarr; 1,000 m)</h2>
    <div class="bar" style="margin:0;">
      <span>Plot y-axis</span>
      <span class="toggle" data-group="i1_share_y">
        <button type="button" data-val="true" class="on">Shared</button>
        <button type="button" data-val="false">Free</button>
      </span>
    </div>
  </div>

  <details class="spec-box">
    <summary>Regression specifications &amp; sample definitions (click to expand)</summary>
    <div class="spec-body">
      <p style="margin:0 0 4px;"><strong>Binary upstream vs. downstream (Across-property):</strong></p>
      $$\\log p_{{it}} = \\alpha + \\beta_1\\,\\mathrm{{UpstreamSpill}}_i + \\beta_2\\,\\bigl(\\mathrm{{UpstreamSpill}}_i \\times A_t\\bigr) + \\beta_3\\,A_t + \\rho\\,\\bigl(\\mathrm{{UpstreamSpill}}_i \\times t\\bigr) + \\boldsymbol{{X}}_i'\\gamma + \\delta_{{\\ell(i)}} + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
      <p style="margin:6px 0 4px;"><strong>Binary upstream vs. downstream (Within-property, 2014–2024 / 2014–2023):</strong></p>
      $$\\log p_{{it}} = \\alpha_i + \\beta_2\\,\\bigl(\\mathrm{{UpstreamSpill}}_i \\times A_t\\bigr) + \\beta_3\\,A_t + \\rho\\,\\bigl(\\mathrm{{UpstreamSpill}}_i \\times t\\bigr) + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
      <p style="margin:6px 0 4px;"><strong>Inverse river-distance weighting (pure spatial, strictly predetermined over 2014–2024):</strong></p>
      $$W^U_i = \\sum_{{j \\in U_R(i)}} \\frac{{100}}{{\\max(r_{{ij}},\\, 10)}}, \\qquad W^D_i = \\sum_{{j \\in D_R(i)}} \\frac{{100}}{{\\max(r_{{ij}},\\, 10)}}$$
      <p style="margin:4px 0 6px;">Both \\(W^U_i \\times A_t\\) and \\(W^D_i \\times A_t\\) (plus \\(W^U_i \\times t,\\, W^D_i \\times t\\) when trend is included) enter simultaneously; one unit equals one overflow 100 m away along the river. A 10 m floor (just above the 1st percentile, 7.5 m) prevents extreme leverage from sub-metre snaps.</p>
      <ul>
        <li><strong>Hydrological direction:</strong> \\(\\mathrm{{UpstreamSpill}}_i = 1\\) means the overflow lies <em>upstream</em> of the property (the property is downstream and receives sewage); \\(0\\) means the overflow lies <em>downstream</em> (placebo).</li>
        <li><strong>Spatial filter:</strong> OS Open Rivers <code>inlandRiver</code> links only (path stays strictly inland), lateral distance to river \\(\\le 250\\text{{ m}}\\) for both property and overflow across all radii \\(R \\in \\{{50, 100, 250, 500, 1000\\}}\\text{{ m}}\\), both Euclidean and along-river distance \\(\\le R\\), zero along-river distance dropped.</li>
        <li><strong>Definitions:</strong> <em>Nearest</em> uses the single closest overflow along the river within \\(R\\); <em>Exclusive</em> retains only properties with strictly upstream or strictly downstream overflow(s) within \\(R\\).</li>
      </ul>
    </div>
  </details>

  <div class="legend">
    <span><i class="swatch" style="background:var(--accent)"></i> Nearest overflow along river</span>
    <span><i class="swatch" style="background:var(--orange)"></i> Exclusive (only upstream vs. only downstream)</span>
    <span><i class="dash-swatch"></i> Main-slide near–far benchmark (95% CI shaded)</span>
    <span class="pill">Thick bars: 90% CI &middot; Thin bars: 95% CI</span>
  </div>

  <div class="two-col">
    <div class="card">
      <div class="card-title">Across-Property Spatial Decay <span class="card-sub">LSOA + Dist &times; Year + Cal. Qtr FE</span></div>
      <div id="i1-decay-across"></div>
    </div>
    <div class="card">
      <div class="card-title">Within-Property Spatial Decay <span class="card-sub">Property + LSOA &times; Year + Cal. Qtr FE</span></div>
      <div id="i1-decay-within"></div>
    </div>
  </div>

  <div class="table-wrap"><table id="i1-headline-table"></table></div>

  <!-- 1b. INVERSE RIVER-DISTANCE WEIGHTING -->
  <div class="section-head" id="i1-idw">
    <h2>1b. Inverse River-Distance Weighting (Up vs. Down Horse-Race)</h2>
  </div>
  <p class="notes" style="margin-top:0;">Pure spatial exposure \\(W^U_i = \\sum_{{j \\in U(i)}} 100/\\max(r_{{ij}}, 10)\\) and \\(W^D_i = \\sum_{{j \\in D(i)}} 100/\\max(r_{{ij}}, 10)\\) interacted with \\(A_t\\) in the same regression. <strong>Diff (Up &minus; Down)</strong> reports \\(\\hat{{\\beta}}_U - \\hat{{\\beta}}_D\\) with its Wald 1 km Conley SE. Preferred LSOA FE shown below; inspect all FE combinations in Section 1d.</p>

  <div class="legend">
    <span><i class="swatch" style="background:var(--accent)"></i> Upstream (&beta;<sub>U</sub>)</span>
    <span><i class="swatch" style="background:#8a9099"></i> Downstream placebo (&beta;<sub>D</sub>)</span>
    <span><i class="swatch" style="background:var(--orange)"></i> Difference (&beta;<sub>U</sub> &minus; &beta;<sub>D</sub>)</span>
  </div>

  <div class="two-col">
    <div class="card">
      <div class="card-title">Across-Property Inverse Distance <span class="card-sub">LSOA + Dist &times; Year + Cal. Qtr FE</span></div>
      <div id="i1-idw-plot-across"></div>
    </div>
    <div class="card">
      <div class="card-title">Within-Property Inverse Distance <span class="card-sub">Property + LSOA &times; Year + Cal. Qtr FE</span></div>
      <div id="i1-idw-plot-within"></div>
    </div>
  </div>

  <div class="table-wrap"><table id="i1-idw-table"></table></div>

  <!-- 1c. EVENT STUDIES -->
  <div class="section-head" id="i1-es">
    <h2>1c. Annual Event Studies &mdash; Idea 1 (Reference Year = 2019)</h2>
  </div>
  <div class="bar">
    <span>Specification</span>
    <span class="toggle" data-group="i1_es_def">
      <button type="button" data-val="nearest" class="on">Nearest overflow</button>
      <button type="button" data-val="exclusive">Exclusive direction</button>
      <button type="button" data-val="idw">Inverse distance (Up &minus; Down)</button>
    </span>
    <span>Radius</span>
    <span class="toggle" data-group="i1_es_rad" id="i1-es-rad-grp">
      <button type="button" data-val="50">50 m</button>
      <button type="button" data-val="100">100 m</button>
      <button type="button" data-val="250">250 m</button>
      <button type="button" data-val="500" class="on">500 m</button>
      <button type="button" data-val="1000">1,000 m</button>
    </span>
  </div>
  <div class="two-col">
    <div class="card">
      <div class="card-title">Across-Property (LSOA + Dist &times; Year + Qtr FE) <span class="card-sub" id="i1-es-meta-across"></span></div>
      <div id="i1-es-across"></div>
    </div>
    <div class="card">
      <div class="card-title">Within-Property (Property + LSOA &times; Year + Qtr FE) <span class="card-sub" id="i1-es-meta-within"></span></div>
      <div id="i1-es-within"></div>
    </div>
  </div>

  <!-- 1d. 2D FE GRID EXPLORER -->
  <div class="section-head" id="i1-fe">
    <h2>1d. Fixed-Effects Matrix Explorer &mdash; Idea 1</h2>
  </div>
  <div class="bar">
    <span>Design</span>
    <span class="toggle" data-group="i1_fe_design">
      <button type="button" data-val="across" class="on">Across-property</button>
      <button type="button" data-val="within">Within-property</button>
    </span>
    <span>Specification</span>
    <span class="toggle" data-group="i1_fe_def">
      <button type="button" data-val="nearest" class="on">Nearest</button>
      <button type="button" data-val="exclusive">Exclusive</button>
      <button type="button" data-val="idw_diff">IDW: Up &minus; Down</button>
      <button type="button" data-val="idw_up">IDW: Up</button>
      <button type="button" data-val="idw_down">IDW: Down</button>
    </span>
    <span>Radius</span>
    <span class="toggle" data-group="i1_fe_rad" id="i1-fe-rad-grp">
      <button type="button" data-val="50">50 m</button>
      <button type="button" data-val="100">100 m</button>
      <button type="button" data-val="250">250 m</button>
      <button type="button" data-val="500" class="on">500 m</button>
      <button type="button" data-val="1000">1,000 m</button>
    </span>
    <span class="key"><i></i> Preferred slide FE</span>
  </div>
  <div class="grids">
    <table class="grid" id="i1-grid-Sales"></table>
    <table class="grid" id="i1-grid-Rentals"></table>
  </div>
  <p class="notes">Each cell reports the 4-decimal estimate and 1 km Conley SE (in parentheses) from a separate regression with the column's location FE and the row's time / area-by-time FE (plus Property FE in within-property regressions). Hover over any cell for estimation N, treated/control counts, distinct properties (within), adjusted R&sup2;, and the linear trend estimate where included.</p>

</div>

<!-- ====================================================================== -->
<!-- TAB 2: IDEA 2 — NEAR RIVER VS FAR FROM RIVER                           -->
<!-- ====================================================================== -->
<div class="tab-panel" id="panel-idea2">

  <div class="section-head first" id="i2-headline">
    <h2>2a. Headline Results: Near vs. Far from Inland River by CSO Vicinity</h2>
  </div>

  <details class="spec-box">
    <summary>Regression specifications &amp; sample definitions (click to expand)</summary>
    <div class="spec-body">
      <p style="margin:0 0 4px;"><strong>Across-property:</strong></p>
      $$\\log p_{{it}} = \\alpha + \\beta_1\\,\\mathrm{{NearRiver}}_i + \\beta_2\\,\\bigl(\\mathrm{{NearRiver}}_i \\times A_t\\bigr) + \\beta_3\\,A_t + \\rho\\,\\bigl(\\mathrm{{NearRiver}}_i \\times t\\bigr) + \\boldsymbol{{X}}_i'\\gamma + \\delta_{{\\ell(i)}} + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
      <p style="margin:6px 0 4px;"><strong>Within-property (repeat transactions, 2014–2024 / 2014–2023):</strong></p>
      $$\\log p_{{it}} = \\alpha_i + \\beta_2\\,\\bigl(\\mathrm{{NearRiver}}_i \\times A_t\\bigr) + \\beta_3\\,A_t + \\rho\\,\\bigl(\\mathrm{{NearRiver}}_i \\times t\\bigr) + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
      <ul>
        <li><strong>Watercourse definition:</strong> straight-line distance to the nearest OS Open Rivers <code>inlandRiver</code> link (consistent with Idea 1 and the upstream/downstream slides).</li>
        <li><strong>Distance bands:</strong> three contiguous (<code>0–100 vs 100–500m</code>, <code>0–250 vs 250–1000m</code>, <code>0–500 vs 500–1000m</code>) and three donut (<code>0–250 vs 500–1000m</code>, <code>0–250 vs 1000–2000m</code>, <code>0–500 vs 1000–2000m</code>).</li>
        <li><strong>CSO-vicinity splits:</strong> <em>All England</em> baseline; <em>CSO &le; 2 km</em> (near a mapped overflow, matching the slides' 2 km sample boundary); <em>CSO &gt; 2 km</em> (placebo); and <em>CSO &gt; 5 km</em> (strict placebo far from any overflow).</li>
      </ul>
    </div>
  </details>

  <div class="legend">
    <span><i class="swatch" style="background:#1d1f23"></i> All England</span>
    <span><i class="swatch" style="background:var(--accent)"></i> CSO &le; 2 km (near overflow)</span>
    <span><i class="swatch" style="background:var(--orange)"></i> CSO &gt; 2 km (placebo)</span>
    <span><i class="swatch" style="background:var(--teal)"></i> CSO &gt; 5 km (strict placebo)</span>
    <span><i class="dash-swatch"></i> Main-slide near–far benchmark (95% CI shaded)</span>
  </div>

  <div class="two-col">
    <div class="card">
      <div class="card-title">Across-Property: NearRiver &times; log(Articles) <span class="card-sub">LSOA + Dist &times; Year + Cal. Qtr FE</span></div>
      <div id="i2-plot-across"></div>
    </div>
    <div class="card">
      <div class="card-title">Within-Property: NearRiver &times; log(Articles) <span class="card-sub">Property + LSOA &times; Year + Cal. Qtr FE</span></div>
      <div id="i2-plot-within"></div>
    </div>
  </div>

  <div class="table-wrap"><table id="i2-summary-across"></table></div>
  <div class="table-wrap"><table id="i2-summary-within"></table></div>

  <!-- 2b. EVENT STUDIES -->
  <div class="section-head" id="i2-es">
    <h2>2b. Annual Event Studies &mdash; Idea 2 (Reference Year = 2019)</h2>
  </div>
  <div class="bar">
    <span>River Band</span>
    <span class="toggle" data-group="i2_es_band">
      <button type="button" data-val="0_100_vs_100_500">0–100 vs 100–500m</button>
      <button type="button" data-val="0_250_vs_250_1000" class="on">0–250 vs 250–1000m</button>
      <button type="button" data-val="0_500_vs_500_1000">0–500 vs 500–1000m</button>
      <button type="button" data-val="0_250_vs_500_1000">0–250 vs 500–1000m</button>
      <button type="button" data-val="0_250_vs_1000_2000">0–250 vs 1–2km</button>
      <button type="button" data-val="0_500_vs_1000_2000">0–500 vs 1–2km</button>
    </span>
    <span>CSO Split</span>
    <span class="toggle" data-group="i2_es_split">
      <button type="button" data-val="cso_le_2km" class="on">CSO &le; 2 km</button>
      <button type="button" data-val="all">All England</button>
      <button type="button" data-val="cso_gt_2km">CSO &gt; 2 km</button>
      <button type="button" data-val="cso_gt_5km">CSO &gt; 5 km</button>
    </span>
  </div>
  <div class="two-col">
    <div class="card">
      <div class="card-title">Across-Property (LSOA + Dist &times; Year + Qtr FE) <span class="card-sub" id="i2-es-meta-across"></span></div>
      <div id="i2-es-across"></div>
    </div>
    <div class="card">
      <div class="card-title">Within-Property (Property + LSOA &times; Year + Qtr FE) <span class="card-sub" id="i2-es-meta-within"></span></div>
      <div id="i2-es-within"></div>
    </div>
  </div>

  <!-- 2c. 2D FE MATRIX EXPLORER -->
  <div class="section-head" id="i2-fe">
    <h2>2c. Fixed-Effects Matrix Explorer &mdash; Idea 2</h2>
  </div>
  <div class="bar">
    <span>Design</span>
    <span class="toggle" data-group="i2_fe_design">
      <button type="button" data-val="across" class="on">Across-property</button>
      <button type="button" data-val="within">Within-property</button>
    </span>
    <span>CSO Split</span>
    <span class="toggle" data-group="i2_fe_split">
      <button type="button" data-val="cso_le_2km" class="on">CSO &le; 2 km</button>
      <button type="button" data-val="all">All England</button>
      <button type="button" data-val="cso_gt_2km">CSO &gt; 2 km</button>
      <button type="button" data-val="cso_gt_5km">CSO &gt; 5 km</button>
    </span>
    <span>River Band</span>
    <span class="toggle" data-group="i2_fe_band">
      <button type="button" data-val="0_100_vs_100_500">0–100 vs 100–500m</button>
      <button type="button" data-val="0_250_vs_250_1000" class="on">0–250 vs 250–1000m</button>
      <button type="button" data-val="0_500_vs_500_1000">0–500 vs 500–1000m</button>
      <button type="button" data-val="0_250_vs_500_1000">0–250 vs 500–1000m</button>
      <button type="button" data-val="0_250_vs_1000_2000">0–250 vs 1–2km</button>
      <button type="button" data-val="0_500_vs_1000_2000">0–500 vs 1–2km</button>
    </span>
    <span class="key"><i></i> Preferred slide FE</span>
  </div>
  <div class="grids">
    <table class="grid" id="i2-grid-Sales"></table>
    <table class="grid" id="i2-grid-Rentals"></table>
  </div>
  <p class="notes">Full 2D FE grid (31 across-property / 12 within-property cells &times; trend on/off) is estimated for every river band and every CSO split (All England, CSO &le; 2 km, CSO &gt; 2 km, CSO &gt; 5 km). Hover over any cell for sample counts, adjusted R&sup2;, and linear trend estimates.</p>

</div>

</main>

<script>
const DATA = {data_json};

const STATE = {{
  tab: "idea1",
  trend: "true",
  i1_share_y: "true",
  i1_es_def: "nearest",
  i1_es_rad: "500",
  i1_fe_design: "across",
  i1_fe_def: "nearest",
  i1_fe_rad: "500",
  i2_es_band: "0_250_vs_250_1000",
  i2_es_split: "cso_le_2km",
  i2_fe_design: "across",
  i2_fe_split: "cso_le_2km",
  i2_fe_band: "0_250_vs_250_1000"
}};

const ACROSS_LOCS = ["None", "District", "MSOA", "LSOA"];
const ACROSS_TIMES = [
  ["None", "None"],
  ["Year", "Year"],
  ["Year + calendar quarter", "Year +<br>calendar quarter"],
  ["Year-quarter", "Year-quarter"],
  ["District x year", "District &times; year"],
  ["District x year + calendar quarter", "District &times; year +<br>calendar quarter"],
  ["District x year + year-quarter", "District &times; year +<br>year-quarter"],
  ["MSOA x year + calendar quarter", "MSOA &times; year +<br>calendar quarter"],
  ["MSOA x year + year-quarter", "MSOA &times; year +<br>year-quarter"],
  ["LSOA x year + calendar quarter", "LSOA &times; year +<br>calendar quarter"],
  ["LSOA x year + year-quarter", "LSOA &times; year +<br>year-quarter"]
];
const ACROSS_SEP = new Set(["Year", "District x year", "MSOA x year + calendar quarter", "LSOA x year + calendar quarter"]);

const WITHIN_LOCS = [
  ["Year", "Year"],
  ["District x year", "District &times; year"],
  ["MSOA x year", "MSOA &times; year"],
  ["LSOA x year", "LSOA &times; year"]
];
const WITHIN_TIMES = [
  ["None", "None"],
  ["Calendar quarter", "Calendar quarter"],
  ["Year-quarter", "Year-quarter"]
];

const I1_RADII = [50, 100, 250, 500, 1000];
const I1_IDW_RADII = [250, 500, 1000];
const I2_BANDS = [
  {{id: "0_100_vs_100_500", label: "0–100m vs 100–500m", type: "Contiguous"}},
  {{id: "0_250_vs_250_1000", label: "0–250m vs 250–1000m", type: "Contiguous"}},
  {{id: "0_500_vs_500_1000", label: "0–500m vs 500–1000m", type: "Contiguous"}},
  {{id: "0_250_vs_500_1000", label: "0–250m vs 500–1000m", type: "Donut"}},
  {{id: "0_250_vs_1000_2000", label: "0–250m vs 1000–2000m", type: "Donut"}},
  {{id: "0_500_vs_1000_2000", label: "0–500m vs 1000–2000m", type: "Donut"}}
];
const I2_SPLITS = [
  {{id: "all", label: "All England", color: "#1d1f23"}},
  {{id: "cso_le_2km", label: "CSO <= 2 km", color: "#2f5d8a"}},
  {{id: "cso_gt_2km", label: "CSO > 2 km", color: "#c96a1b"}},
  {{id: "cso_gt_5km", label: "CSO > 5 km", color: "#1e7c6d"}}
];

const st = p => (p == null || Number.isNaN(p)) ? "" : (p < 0.01 ? "***" : (p < 0.05 ? "**" : (p < 0.1 ? "*" : "")));
const f4 = x => (x == null || Number.isNaN(x)) ? "&mdash;" : ((x < -1e-9 ? "&minus;" : "") + Math.abs(x).toFixed(4));
const f3 = x => (x == null || Number.isNaN(x)) ? "&mdash;" : ((x < -1e-9 ? "&minus;" : "") + Math.abs(x).toFixed(3));
const fmtInt = n => (n == null || Number.isNaN(n)) ? "&mdash;" : Math.round(n).toLocaleString("en-GB");
const fmtCompact = n => n >= 1e6 ? (n / 1e6).toFixed(2) + "M" : (n >= 1e3 ? Math.round(n / 1e3) + "k" : String(n));

function prefFilter(design) {{
  return design === "across"
    ? {{location: "LSOA", time: "District x year + calendar quarter"}}
    : {{location: "LSOA x year", time: "Calendar quarter"}};
}}

function getBench(design, market, trendBool) {{
  const pf = design === "across" ? prefFilter(design)
    : {{location: "Property", time: "LSOA x year + calendar quarter"}};
  return DATA.benchmarks.find(r =>
    r.design === design && r.market === market && r.trend === trendBool &&
    r.location === pf.location && r.time === pf.time
  );
}}

function niceRange(vals) {{
  let mn = Math.min(...vals, 0), mx = Math.max(...vals, 0);
  const span = Math.max(mx - mn, 0.01);
  const rawStep = span / 4;
  const pow = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / pow;
  const step = (norm <= 1.2 ? 1 : norm <= 2.2 ? 2 : norm <= 5.2 ? 5 : 10) * pow;
  const lo = Math.floor((mn - 0.08 * span) / step) * step;
  const hi = Math.ceil((mx + 0.08 * span) / step) * step;
  const ticks = [];
  for (let v = lo; v <= hi + step * 1e-6; v += step) ticks.push(Math.round(v / step) * step);
  return {{lo, hi, step, ticks}};
}}

function cellTooltip(r, metric = "estimate") {{
  const parts = [`N = ${{fmtInt(r.nobs)}}`];
  if (r.n_treated != null && r.n_control != null) {{
    const lbl = r.kind === "idw" ? "Pos Up / Pos Down" : "Treated / Control";
    parts.push(`${{lbl}} = ${{fmtInt(r.n_treated)}} / ${{fmtInt(r.n_control)}}`);
  }}
  if (r.n_properties != null) parts.push(`Properties = ${{fmtInt(r.n_properties)}}`);
  if (r.adj_r2 != null) parts.push(`Adj. R² = ${{r.adj_r2.toFixed(4)}}`);
  if (r.trend_est != null) parts.push(`Linear trend = ${{r.trend_est.toFixed(4)}} (${{r.trend_se.toFixed(4)}})`);
  if (r.kind === "idw") {{
    parts.push(`Up = ${{r.up_est.toFixed(4)}} (${{r.up_se.toFixed(4)}}), Down = ${{r.down_est.toFixed(4)}} (${{r.down_se.toFixed(4)}})`);
  }}
  return parts.join(" | ");
}}

function metricVals(r, mode = "default") {{
  if (!r) return null;
  if (mode === "idw_up") return {{b: r.up_est, se: r.up_se, p: r.up_p}};
  if (mode === "idw_down") return {{b: r.down_est, se: r.down_se, p: r.down_p}};
  return {{b: r.estimate, se: r.std_error, p: r.p_value}};
}}

function stdCell(r, mode = "default") {{
  const mv = metricVals(r, mode);
  if (!mv) return '<td class="na">&mdash;</td>';
  return `<td title="${{cellTooltip(r)}}"><span class="c">${{f4(mv.b)}}${{st(mv.p)}}</span><span class="s">(${{f4(mv.se)}})</span></td>`;
}}

// ============================================================================
// EXECUTIVE SNAPSHOT TABLE
// ============================================================================
function renderSnapshot() {{
  const tr = STATE.trend === "true";
  const pfA = prefFilter("across"), pfW = prefFilter("within");

  const getI1 = (defn, rad, des, mkt) => {{
    const pf = des === "across" ? pfA : pfW;
    return DATA.idea1_did.find(r =>
      r.definition === defn && r.radius_m === rad && r.design === des &&
      r.market === mkt && r.trend === tr && r.location === pf.location && r.time === pf.time
    );
  }};
  const getI2 = (sp, band, des, mkt) => {{
    const pf = des === "across" ? pfA : pfW;
    return DATA.idea2_did.find(r =>
      r.split_id === sp && r.band_id === band && r.design === des &&
      r.market === mkt && r.trend === tr && r.location === pf.location && r.time === pf.time
    );
  }};

  const cols = [["across", "Sales"], ["across", "Rentals"], ["within", "Sales"], ["within", "Rentals"]];
  const rowHTML = (label, getter, cls = "") =>
    `<tr class="${{cls}}"><th>${{label}}</th>${{cols.map(([d, m]) => stdCell(getter(d, m))).join("")}}</tr>`;

  let html = `<caption>Executive Snapshot &mdash; Preferred LSOA FE (${{tr ? "Linear Trend Included" : "Linear Trend Excluded"}})</caption>
    <thead>
      <tr class="group">
        <th class="left" rowspan="2">Specification</th>
        <th colspan="2">Across-Property (LSOA + Dist &times; Yr + Qtr)</th>
        <th colspan="2">Within-Property (Prop + LSOA &times; Yr + Qtr)</th>
      </tr>
      <tr><th>Sales (2014–2024)</th><th>Rentals (2014–2023)</th><th>Sales (2014–2024)</th><th>Rentals (2014–2023)</th></tr>
    </thead><tbody>`;

  html += rowHTML("Main-slide benchmark: Near CSO (0–500 m vs. 1–2 km)", (d, m) => getBench(d, m, tr), "bench-row");
  html += `<tr class="panel-row"><td colspan="5">Idea 1: Upstream vs. Downstream Overflows (inland rivers, &le; 250 m lateral)</td></tr>`;
  html += rowHTML("Nearest overflow: R = 50 m", (d, m) => getI1("nearest", 50, d, m));
  html += rowHTML("Nearest overflow: R = 100 m", (d, m) => getI1("nearest", 100, d, m));
  html += rowHTML("Nearest overflow: R = 250 m", (d, m) => getI1("nearest", 250, d, m));
  html += rowHTML("Nearest overflow: R = 500 m", (d, m) => getI1("nearest", 500, d, m));
  html += rowHTML("Inverse river distance (Up &minus; Down, R = 1,000 m, per 100 m weight)", (d, m) => getI1("idw", 1000, d, m));
  html += `<tr class="panel-row"><td colspan="5">Idea 2: Near vs. Far from Inland River</td></tr>`;
  html += rowHTML("0–250 m vs. 250–1,000 m &mdash; All England", (d, m) => getI2("all", "0_250_vs_250_1000", d, m));
  html += rowHTML("0–250 m vs. 250–1,000 m &mdash; CSO &le; 2 km", (d, m) => getI2("cso_le_2km", "0_250_vs_250_1000", d, m));
  html += rowHTML("0–250 m vs. 250–1,000 m &mdash; CSO &gt; 2 km (placebo)", (d, m) => getI2("cso_gt_2km", "0_250_vs_250_1000", d, m));
  html += rowHTML("0–250 m vs. 250–1,000 m &mdash; CSO &gt; 5 km (strict placebo)", (d, m) => getI2("cso_gt_5km", "0_250_vs_250_1000", d, m));
  html += rowHTML("0–250 m vs. 1,000–2,000 m &mdash; CSO &le; 2 km", (d, m) => getI2("cso_le_2km", "0_250_vs_1000_2000", d, m));
  html += rowHTML("0–250 m vs. 1,000–2,000 m &mdash; CSO &gt; 2 km (placebo)", (d, m) => getI2("cso_gt_2km", "0_250_vs_1000_2000", d, m));
  html += rowHTML("0–250 m vs. 1,000–2,000 m &mdash; CSO &gt; 5 km (strict placebo)", (d, m) => getI2("cso_gt_5km", "0_250_vs_1000_2000", d, m));
  html += `</tbody>`;
  document.getElementById("exec-snapshot").innerHTML = html;
}}

// ============================================================================
// IDEA 1: SPATIAL DECAY PLOT (50 -> 1000m) + HEADLINE TABLE + IDW TRIAD
// ============================================================================
function drawDecaySVG(containerId, design) {{
  const el = document.getElementById(containerId);
  const tr = STATE.trend === "true";
  const shareY = STATE.i1_share_y === "true";
  const pf = prefFilter(design);
  const markets = ["Sales", "Rentals"];
  const defs = [
    {{id: "nearest", label: "Nearest", color: "#2f5d8a", dx: -7}},
    {{id: "exclusive", label: "Exclusive", color: "#c96a1b", dx: 7}}
  ];

  const getR = (mkt, rad, defn) => DATA.idea1_did.find(r =>
    r.design === design && r.market === mkt && r.radius_m === rad && r.definition === defn &&
    r.trend === tr && r.location === pf.location && r.time === pf.time
  );

  // Collect ranges
  const panelVals = markets.map(mkt => {{
    const vals = [0];
    const bm = getBench(design, mkt, tr);
    if (bm) vals.push(bm.estimate - 1.96 * bm.std_error, bm.estimate + 1.96 * bm.std_error);
    I1_RADII.forEach(rad => defs.forEach(d => {{
      const r = getR(mkt, rad, d.id);
      if (r) vals.push(r.estimate - 1.96 * r.std_error, r.estimate + 1.96 * r.std_error);
    }}));
    return vals;
  }});
  const sharedRange = niceRange([...panelVals[0], ...panelVals[1]]);
  const ranges = shareY ? [sharedRange, sharedRange] : panelVals.map(niceRange);

  const W = 560, leftM = 52, rightM = 16, topM = 18, panelH = 148, gapM = 46, botM = 34;
  const H = topM + panelH * 2 + gapM + botM;
  const plotW = W - leftM - rightM;
  const xPos = idx => leftM + ((idx + 0.5) / I1_RADII.length) * plotW;

  let svg = `<svg viewBox="0 0 ${{W}} ${{H}}" xmlns="http://www.w3.org/2000/svg">`;

  markets.forEach((mkt, mi) => {{
    const y0 = topM + mi * (panelH + gapM);
    const rg = ranges[mi];
    const yScale = v => y0 + panelH - ((v - rg.lo) / (rg.hi - rg.lo)) * panelH;
    const bm = getBench(design, mkt, tr);

    svg += `<text x="${{leftM}}" y="${{y0 - 5}}" font-size="11.5" font-weight="600" fill="#1d1f23">${{mkt}}</text>`;
    svg += `<rect x="${{leftM}}" y="${{y0}}" width="${{plotW}}" height="${{panelH}}" fill="#fafbfc" stroke="#e3e5e8"/>`;

    // Main-slide benchmark band & dashed line
    if (bm) {{
      const yB = yScale(bm.estimate);
      const yBlo = Math.min(y0 + panelH, Math.max(y0, yScale(bm.estimate - 1.96 * bm.std_error)));
      const yBhi = Math.min(y0 + panelH, Math.max(y0, yScale(bm.estimate + 1.96 * bm.std_error)));
      svg += `<rect x="${{leftM}}" y="${{yBhi.toFixed(1)}}" width="${{plotW}}" height="${{Math.max(1, yBlo - yBhi).toFixed(1)}}" fill="#6b7078" opacity="0.10"/>`;
      svg += `<line x1="${{leftM}}" y1="${{yB.toFixed(1)}}" x2="${{leftM + plotW}}" y2="${{yB.toFixed(1)}}" stroke="#6b7078" stroke-dasharray="4,3" stroke-width="1.1"/>`;
      svg += `<text x="${{leftM + plotW - 4}}" y="${{(yB - 3).toFixed(1)}}" text-anchor="end" font-size="9" fill="#6b7078">Slide: ${{bm.estimate.toFixed(3)}}</text>`;
    }}

    // Y gridlines
    rg.ticks.forEach(tv => {{
      const y = yScale(tv);
      if (y < y0 - 1 || y > y0 + panelH + 1) return;
      const isZero = Math.abs(tv) < 1e-9;
      svg += `<line x1="${{leftM}}" y1="${{y.toFixed(1)}}" x2="${{leftM + plotW}}" y2="${{y.toFixed(1)}}" stroke="${{isZero ? '#8a9099' : '#edf0f4'}}" stroke-width="${{isZero ? 1 : 0.8}}"/>`;
      svg += `<text x="${{leftM - 6}}" y="${{(y + 3).toFixed(1)}}" text-anchor="end" font-size="9.5" fill="#6b7078">${{tv.toFixed(rg.step < 0.01 ? 3 : 2)}}</text>`;
    }});

    // Plot series
    defs.forEach(d => {{
      const pts = [];
      I1_RADII.forEach((rad, ri) => {{
        const r = getR(mkt, rad, d.id);
        if (!r) return;
        const x = xPos(ri) + d.dx;
        const y = yScale(r.estimate);
        const y95lo = yScale(r.estimate - 1.96 * r.std_error);
        const y95hi = yScale(r.estimate + 1.96 * r.std_error);
        const y90lo = yScale(r.estimate - 1.645 * r.std_error);
        const y90hi = yScale(r.estimate + 1.645 * r.std_error);
        pts.push(`${{x.toFixed(1)}},${{y.toFixed(1)}}`);
        const tip = `${{mkt}} | ${{d.label}} R=${{rad}}m: ${{r.estimate.toFixed(4)}} (SE ${{r.std_error.toFixed(4)}}, N=${{fmtInt(r.nobs)}})`;
        svg += `<g><title>${{tip}}</title>`;
        svg += `<line x1="${{x.toFixed(1)}}" y1="${{y95lo.toFixed(1)}}" x2="${{x.toFixed(1)}}" y2="${{y95hi.toFixed(1)}}" stroke="${{d.color}}" stroke-width="1.2" opacity="0.75"/>`;
        svg += `<line x1="${{x.toFixed(1)}}" y1="${{y90lo.toFixed(1)}}" x2="${{x.toFixed(1)}}" y2="${{y90hi.toFixed(1)}}" stroke="${{d.color}}" stroke-width="2.6" opacity="0.85"/>`;
        svg += `<circle cx="${{x.toFixed(1)}}" cy="${{y.toFixed(1)}}" r="3.2" fill="${{d.color}}"/>`;
        svg += `</g>`;
      }});
      if (pts.length > 1) {{
        svg += `<polyline fill="none" stroke="${{d.color}}" stroke-width="1" opacity="0.45" points="${{pts.join(' ')}}"/>`;
      }}
    }});

    // X ticks + N label beneath each radius
    I1_RADII.forEach((rad, ri) => {{
      const x = xPos(ri);
      const rNear = getR(mkt, rad, "nearest");
      const nLbl = rNear ? `N=${{fmtCompact(rNear.nobs)}}` : "";
      svg += `<text x="${{x.toFixed(1)}}" y="${{y0 + panelH + 13}}" text-anchor="middle" font-size="10" fill="#1d1f23">${{rad}}m</text>`;
      svg += `<text x="${{x.toFixed(1)}}" y="${{y0 + panelH + 24}}" text-anchor="middle" font-size="8.8" fill="#8a9099">${{nLbl}}</text>`;
    }});
  }});

  svg += `</svg>`;
  el.innerHTML = svg;
}}

function renderIdea1Headline() {{
  const tr = STATE.trend === "true";
  const pfA = prefFilter("across"), pfW = prefFilter("within");
  drawDecaySVG("i1-decay-across", "across");
  drawDecaySVG("i1-decay-within", "within");

  // Compact 5-radius table
  const getR = (defn, rad, des, mkt) => {{
    const pf = des === "across" ? pfA : pfW;
    return DATA.idea1_did.find(r =>
      r.definition === defn && r.radius_m === rad && r.design === des &&
      r.market === mkt && r.trend === tr && r.location === pf.location && r.time === pf.time
    );
  }};

  let html = `<caption>Idea 1 Binary Summary &mdash; Preferred LSOA FE (${{tr ? "Linear Trend Included" : "No Linear Trend"}})</caption>
    <thead>
      <tr class="group">
        <th class="left" rowspan="2">Radius</th>
        <th colspan="4">Across-Property (LSOA + Dist &times; Yr + Qtr)</th>
        <th colspan="4">Within-Property (Prop + LSOA &times; Yr + Qtr)</th>
      </tr>
      <tr>
        <th>Sales</th><th>N (Up/Dn)</th><th>Rentals</th><th>N (Up/Dn)</th>
        <th>Sales</th><th>N (Props)</th><th>Rentals</th><th>N (Props)</th>
      </tr>
    </thead><tbody>`;

  [["nearest", "Nearest overflow along river"], ["exclusive", "Exclusive (only upstream vs. only downstream)"]].forEach(([defn, lbl]) => {{
    html += `<tr class="panel-row"><td colspan="9">${{lbl}}</td></tr>`;
    I1_RADII.forEach(rad => {{
      const aS = getR(defn, rad, "across", "Sales"), aR = getR(defn, rad, "across", "Rentals");
      const wS = getR(defn, rad, "within", "Sales"), wR = getR(defn, rad, "within", "Rentals");
      const nCellA = r => r ? `<td>${{fmtCompact(r.nobs)}}<span class="m">${{fmtCompact(r.n_treated)}}/${{fmtCompact(r.n_control)}}</span></td>` : '<td class="na">&mdash;</td>';
      const nCellW = r => r ? `<td>${{fmtCompact(r.nobs)}}<span class="m">(${{fmtCompact(r.n_properties)}})</span></td>` : '<td class="na">&mdash;</td>';
      html += `<tr><th>R = ${{rad}} m</th>${{stdCell(aS)}}${{nCellA(aS)}}${{stdCell(aR)}}${{nCellA(aR)}}${{stdCell(wS)}}${{nCellW(wS)}}${{stdCell(wR)}}${{nCellW(wR)}}</tr>`;
    }});
  }});
  html += `</tbody>`;
  document.getElementById("i1-headline-table").innerHTML = html;
}}

function drawIDWSVG(containerId, design) {{
  const el = document.getElementById(containerId);
  const tr = STATE.trend === "true";
  const pf = prefFilter(design);
  const markets = ["Sales", "Rentals"];
  const series = [
    {{key: "idw_up", label: "Upstream", color: "#2f5d8a"}},
    {{key: "idw_down", label: "Downstream (placebo)", color: "#8a9099"}},
    {{key: "default", label: "Diff (Up - Down)", color: "#c96a1b"}}
  ];
  const groups = I1_IDW_RADII.map(r => ({{id: r, label: `R = ${{r}} m`}}));

  const getRow = (mkt, rad, skey) => {{
    const r = DATA.idea1_did.find(x =>
      x.definition === "idw" && x.radius_m === rad && x.design === design &&
      x.market === mkt && x.trend === tr && x.location === pf.location && x.time === pf.time
    );
    if (!r) return null;
    const mv = metricVals(r, skey);
    return {{estimate: mv.b, std_error: mv.se, p_value: mv.p, nobs: r.nobs}};
  }};

  drawForestSVG(el, groups, series, getRow, null, 72);
}}

function renderIdea1IDW() {{
  const tr = STATE.trend === "true";
  const pfA = prefFilter("across"), pfW = prefFilter("within");
  drawIDWSVG("i1-idw-plot-across", "across");
  drawIDWSVG("i1-idw-plot-within", "within");

  const getR = (rad, des, mkt) => {{
    const pf = des === "across" ? pfA : pfW;
    return DATA.idea1_did.find(r =>
      r.definition === "idw" && r.radius_m === rad && r.design === des &&
      r.market === mkt && r.trend === tr && r.location === pf.location && r.time === pf.time
    );
  }};

  let html = `<caption>Inverse River-Distance Estimates (per 100 m along-river weight) &mdash; Preferred LSOA FE (${{tr ? "Trend Included" : "No Trend"}})</caption>
    <thead>
      <tr class="group">
        <th class="left" rowspan="2">Radius</th>
        <th colspan="4">House Sales (2014–2024)</th>
        <th colspan="4">House Rentals (2014–2023)</th>
      </tr>
      <tr>
        <th>Up (&beta;<sub>U</sub>)</th><th>Down (&beta;<sub>D</sub>)</th><th>Diff (Up &minus; Down)</th><th>N</th>
        <th>Up (&beta;<sub>U</sub>)</th><th>Down (&beta;<sub>D</sub>)</th><th>Diff (Up &minus; Down)</th><th>N</th>
      </tr>
    </thead><tbody>`;

  [["across", "Across-Property (LSOA + District &times; Year + Calendar Quarter FE)"],
   ["within", "Within-Property (Property + LSOA &times; Year + Calendar Quarter FE)"]].forEach(([des, lbl]) => {{
    html += `<tr class="panel-row"><td colspan="9">${{lbl}}</td></tr>`;
    I1_IDW_RADII.forEach(rad => {{
      const s = getR(rad, des, "Sales"), r = getR(rad, des, "Rentals");
      const nCell = x => x ? `<td>${{fmtCompact(x.nobs)}}${{x.n_properties ? `<span class="m">(${{fmtCompact(x.n_properties)}})</span>` : ""}}</td>` : '<td class="na">&mdash;</td>';
      html += `<tr><th>R = ${{rad}} m</th>${{stdCell(s, "idw_up")}}${{stdCell(s, "idw_down")}}${{stdCell(s, "default")}}${{nCell(s)}}${{stdCell(r, "idw_up")}}${{stdCell(r, "idw_down")}}${{stdCell(r, "default")}}${{nCell(r)}}</tr>`;
    }});
  }});
  html += `</tbody>`;
  document.getElementById("i1-idw-table").innerHTML = html;
}}

// ============================================================================
// GENERIC CRISP FOREST PLOT (used by Idea 1 IDW and Idea 2 Headline)
// ============================================================================
function drawForestSVG(el, groups, series, getRow, getBenchmarkFn = null, leftM = 148) {{
  const markets = ["Sales", "Rentals"];
  const W = 560, rightM = 18, topM = 18, gapM = 30, botM = 24;
  const rowH = Math.max(25, series.length * 9.5 + 8);
  const panelH = groups.length * rowH;
  const H = topM + panelH * 2 + gapM + botM;
  const plotW = W - leftM - rightM;

  let svg = `<svg viewBox="0 0 ${{W}} ${{H}}" xmlns="http://www.w3.org/2000/svg">`;

  markets.forEach((mkt, mi) => {{
    const y0 = topM + mi * (panelH + gapM);
    const vals = [0];
    const bm = getBenchmarkFn ? getBenchmarkFn(mkt) : null;
    if (bm) vals.push(bm.estimate - 1.96 * bm.std_error, bm.estimate + 1.96 * bm.std_error);
    groups.forEach(g => series.forEach(s => {{
      const r = getRow(mkt, g.id, s.key || s.id);
      if (r && r.estimate != null) vals.push(r.estimate - 1.96 * r.std_error, r.estimate + 1.96 * r.std_error);
    }}));
    const rg = niceRange(vals);
    const xScale = v => leftM + ((v - rg.lo) / (rg.hi - rg.lo)) * plotW;

    svg += `<text x="${{leftM}}" y="${{y0 - 5}}" font-size="11.5" font-weight="600" fill="#1d1f23">${{mkt}}</text>`;
    svg += `<rect x="${{leftM}}" y="${{y0}}" width="${{plotW}}" height="${{panelH}}" fill="#fafbfc" stroke="#e3e5e8"/>`;

    if (bm) {{
      const xb = xScale(bm.estimate);
      const xlo = Math.max(leftM, xScale(bm.estimate - 1.96 * bm.std_error));
      const xhi = Math.min(leftM + plotW, xScale(bm.estimate + 1.96 * bm.std_error));
      svg += `<rect x="${{xlo.toFixed(1)}}" y="${{y0}}" width="${{Math.max(1, xhi - xlo).toFixed(1)}}" height="${{panelH}}" fill="#6b7078" opacity="0.10"/>`;
      svg += `<line x1="${{xb.toFixed(1)}}" y1="${{y0}}" x2="${{xb.toFixed(1)}}" y2="${{y0 + panelH}}" stroke="#6b7078" stroke-dasharray="4,3" stroke-width="1.1"/>`;
    }}

    rg.ticks.forEach(tv => {{
      const x = xScale(tv);
      if (x < leftM - 1 || x > leftM + plotW + 1) return;
      const isZero = Math.abs(tv) < 1e-9;
      svg += `<line x1="${{x.toFixed(1)}}" y1="${{y0}}" x2="${{x.toFixed(1)}}" y2="${{y0 + panelH}}" stroke="${{isZero ? '#8a9099' : '#edf0f4'}}" stroke-width="${{isZero ? 1 : 0.8}}"/>`;
      svg += `<text x="${{x.toFixed(1)}}" y="${{y0 + panelH + 13}}" text-anchor="middle" font-size="9.2" fill="#6b7078">${{tv.toFixed(rg.step < 0.01 ? 3 : 2)}}</text>`;
    }});

    groups.forEach((g, gi) => {{
      const yc = y0 + (gi + 0.5) * rowH;
      if (gi > 0) svg += `<line x1="${{leftM}}" y1="${{y0 + gi * rowH}}" x2="${{leftM + plotW}}" y2="${{y0 + gi * rowH}}" stroke="#eef0f3"/>`;
      svg += `<text x="${{leftM - 8}}" y="${{(yc + 3.5).toFixed(1)}}" text-anchor="end" font-size="10.2" fill="#3a3f47">${{g.label}}</text>`;

      series.forEach((s, si) => {{
        const r = getRow(mkt, g.id, s.key || s.id);
        if (!r || r.estimate == null) return;
        const y = yc + (si - (series.length - 1) / 2) * 7.2;
        const lo95 = xScale(r.estimate - 1.96 * r.std_error);
        const hi95 = xScale(r.estimate + 1.96 * r.std_error);
        const lo90 = xScale(r.estimate - 1.645 * r.std_error);
        const hi90 = xScale(r.estimate + 1.645 * r.std_error);
        const xm = xScale(r.estimate);
        const tip = `${{mkt}} | ${{g.label}} | ${{s.label}}: ${{r.estimate.toFixed(4)}} (SE ${{r.std_error.toFixed(4)}}, N=${{fmtInt(r.nobs)}})`;
        svg += `<g><title>${{tip}}</title>`;
        svg += `<line x1="${{lo95.toFixed(1)}}" y1="${{y.toFixed(1)}}" x2="${{hi95.toFixed(1)}}" y2="${{y.toFixed(1)}}" stroke="${{s.color}}" stroke-width="1.2" opacity="0.78"/>`;
        svg += `<line x1="${{lo90.toFixed(1)}}" y1="${{y.toFixed(1)}}" x2="${{hi90.toFixed(1)}}" y2="${{y.toFixed(1)}}" stroke="${{s.color}}" stroke-width="2.4" opacity="0.85"/>`;
        svg += `<circle cx="${{xm.toFixed(1)}}" cy="${{y.toFixed(1)}}" r="2.9" fill="${{s.color}}"/>`;
        svg += `</g>`;
      }});
    }});
  }});

  svg += `</svg>`;
  el.innerHTML = svg;
}}

// ============================================================================
// EVENT STUDIES (with joint 2014-2018 pre-trend p-value)
// ============================================================================
function drawEventStudySVG(containerId, metaId, rowsSales, rowsRentals) {{
  const el = document.getElementById(containerId);
  const metaEl = document.getElementById(metaId);
  const all = [...rowsSales, ...rowsRentals];
  if (all.length === 0) {{
    el.innerHTML = '<p class="notes">No event-study estimates for this selection.</p>';
    if (metaEl) metaEl.textContent = "";
    return;
  }}

  const pS = rowsSales[0] ? rowsSales[0].pretrend_p : null;
  const pR = rowsRentals[0] ? rowsRentals[0].pretrend_p : null;
  if (metaEl) {{
    const fp = p => (p == null || Number.isNaN(p)) ? "—" : (p < 0.001 ? "<0.001" : p.toFixed(3));
    metaEl.textContent = `Pre-trend p (2014–18): Sales ${{fp(pS)}} · Rentals ${{fp(pR)}}`;
  }}

  const W = 560, H = 250, leftM = 50, rightM = 16, topM = 18, botM = 30;
  const plotW = W - leftM - rightM, plotH = H - topM - botM;
  const years = [2014, 2015, 2016, 2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024];

  const vals = [0];
  all.forEach(r => {{
    if (r.estimate != null) vals.push(r.estimate - 1.96 * (r.std_error || 0), r.estimate + 1.96 * (r.std_error || 0));
  }});
  const rg = niceRange(vals);
  const xScale = yr => leftM + ((yr - 2014) / 10) * plotW;
  const yScale = v => topM + plotH - ((v - rg.lo) / (rg.hi - rg.lo)) * plotH;

  let svg = `<svg viewBox="0 0 ${{W}} ${{H}}" xmlns="http://www.w3.org/2000/svg">`;
  svg += `<rect x="${{leftM}}" y="${{topM}}" width="${{plotW}}" height="${{plotH}}" fill="#fafbfc" stroke="#e3e5e8"/>`;
  const x21 = xScale(2020.5);
  svg += `<rect x="${{x21.toFixed(1)}}" y="${{topM}}" width="${{(leftM + plotW - x21).toFixed(1)}}" height="${{plotH}}" fill="#eef3f8" opacity="0.7"/>`;

  rg.ticks.forEach(tv => {{
    const y = yScale(tv);
    if (y < topM - 1 || y > topM + plotH + 1) return;
    const isZero = Math.abs(tv) < 1e-9;
    svg += `<line x1="${{leftM}}" y1="${{y.toFixed(1)}}" x2="${{leftM + plotW}}" y2="${{y.toFixed(1)}}" stroke="${{isZero ? '#6b7078' : '#edf0f4'}}" ${{isZero ? 'stroke-dasharray="3,3"' : ''}}/>`;
    svg += `<text x="${{leftM - 6}}" y="${{(y + 3).toFixed(1)}}" text-anchor="end" font-size="9.5" fill="#6b7078">${{tv.toFixed(rg.step < 0.01 ? 3 : 2)}}</text>`;
  }});

  years.forEach(yr => {{
    const x = xScale(yr);
    svg += `<line x1="${{x.toFixed(1)}}" y1="${{topM + plotH}}" x2="${{x.toFixed(1)}}" y2="${{topM + plotH + 3.5}}" stroke="#9aa0a8"/>`;
    svg += `<text x="${{x.toFixed(1)}}" y="${{topM + plotH + 15}}" text-anchor="middle" font-size="9.5" fill="#6b7078">${{yr}}</text>`;
  }});

  const plotSeries = (rows, color, dx, label) => {{
    const sorted = [...rows].sort((a, b) => a.year - b.year);
    if (!sorted.length) return;
    const pts = sorted.map(r => `${{(xScale(r.year) + dx).toFixed(1)}},${{yScale(r.estimate).toFixed(1)}}`).join(" ");
    svg += `<polyline fill="none" stroke="${{color}}" stroke-width="1.4" opacity="0.8" points="${{pts}}"/>`;
    sorted.forEach(r => {{
      const x = xScale(r.year) + dx, y = yScale(r.estimate);
      const ylo = yScale(r.estimate - 1.96 * (r.std_error || 0));
      const yhi = yScale(r.estimate + 1.96 * (r.std_error || 0));
      const tip = `${{label}} ${{r.year}}: ${{r.estimate.toFixed(4)}} (SE ${{(r.std_error || 0).toFixed(4)}}, N=${{fmtInt(r.nobs)}})`;
      svg += `<g><title>${{tip}}</title>`;
      if (r.std_error > 0) svg += `<line x1="${{x.toFixed(1)}}" y1="${{ylo.toFixed(1)}}" x2="${{x.toFixed(1)}}" y2="${{yhi.toFixed(1)}}" stroke="${{color}}" stroke-width="1.3" opacity="0.8"/>`;
      svg += `<circle cx="${{x.toFixed(1)}}" cy="${{y.toFixed(1)}}" r="3" fill="${{color}}"/>`;
      svg += `</g>`;
    }});
  }};

  plotSeries(rowsSales, "#2f5d8a", -3, "Sales");
  plotSeries(rowsRentals, "#c96a1b", 3, "Rentals");

  svg += `<circle cx="${{leftM + 10}}" cy="${{topM + 11}}" r="3" fill="#2f5d8a"/>`;
  svg += `<text x="${{leftM + 18}}" y="${{topM + 14.5}}" font-size="10" fill="#1d1f23">Sales (2014–2024)</text>`;
  svg += `<circle cx="${{leftM + 124}}" cy="${{topM + 11}}" r="3" fill="#c96a1b"/>`;
  svg += `<text x="${{leftM + 132}}" y="${{topM + 14.5}}" font-size="10" fill="#1d1f23">Rentals (2014–2023)</text>`;
  svg += `<text x="${{leftM + plotW - 4}}" y="${{topM + 13}}" text-anchor="end" font-size="9" fill="#6b7078">Shaded: 2021+ surge</text>`;
  svg += `</svg>`;
  el.innerHTML = svg;
}}

function renderIdea1ES() {{
  const defn = STATE.i1_es_def;
  const isIDW = defn === "idw";
  // Disable 50/100m buttons when IDW is active
  document.querySelectorAll("#i1-es-rad-grp button").forEach(b => {{
    const rv = parseInt(b.dataset.val, 10);
    b.disabled = isIDW && rv < 250;
  }});
  if (isIDW && parseInt(STATE.i1_es_rad, 10) < 250) {{
    STATE.i1_es_rad = "1000";
    syncToggleUI("i1_es_rad", "1000");
  }}
  const rad = parseInt(STATE.i1_es_rad, 10);
  const f = (des, mkt) => DATA.idea1_es.filter(r => r.design === des && r.market === mkt && r.definition === defn && r.radius_m === rad);
  drawEventStudySVG("i1-es-across", "i1-es-meta-across", f("across", "Sales"), f("across", "Rentals"));
  drawEventStudySVG("i1-es-within", "i1-es-meta-within", f("within", "Sales"), f("within", "Rentals"));
}}

// ============================================================================
// REPO-STANDARD 2D FE MATRIX RENDERER (matched to 2026-11-16 & 2026-12-02)
// ============================================================================
function renderFEGrid(tablePrefix, design, lookupFn, mode = "default") {{
  const pf = prefFilter(design);
  ["Sales", "Rentals"].forEach(mkt => {{
    const el = document.getElementById(`${{tablePrefix}}-${{mkt}}`);
    let html = `<caption>House ${{mkt}} (${{mkt === "Sales" ? "2014–2024" : "2014–2023"}})</caption>`;

    if (design === "across") {{
      html += `<thead><tr><th class="left">Time / Area &times; Year FE</th>${{ACROSS_LOCS.map(l => `<th>${{l}}</th>`).join("")}}</tr></thead><tbody>`;
      ACROSS_TIMES.forEach(([tKey, tLabel]) => {{
        const sep = ACROSS_SEP.has(tKey) ? ' class="sep"' : "";
        html += `<tr${{sep}}><th>${{tLabel}}</th>`;
        ACROSS_LOCS.forEach(lKey => {{
          const r = lookupFn(mkt, lKey, tKey);
          const k = `${{lKey}}|${{tKey}}`;
          const isHead = (lKey === pf.location && tKey === pf.time);
          const mv = metricVals(r, mode);
          if (!mv) {{
            html += `<td class="na" data-k="${{k}}">&mdash;</td>`;
          }} else {{
            html += `<td class="${{isHead ? "head" : ""}}" data-k="${{k}}" title="${{cellTooltip(r)}}"><span class="c">${{f4(mv.b)}}${{st(mv.p)}}</span><span class="s">(${{f4(mv.se)}})</span></td>`;
          }}
        }});
        html += `</tr>`;
      }});
      html += `</tbody>`;
    }} else {{
      html += `<thead><tr><th class="left">Property + Area &times; Year FE</th>${{WITHIN_TIMES.map(([, lbl]) => `<th>${{lbl}}</th>`).join("")}}</tr></thead><tbody>`;
      WITHIN_LOCS.forEach(([lKey, lLabel]) => {{
        html += `<tr><th>${{lLabel}}</th>`;
        WITHIN_TIMES.forEach(([tKey]) => {{
          const r = lookupFn(mkt, lKey, tKey);
          const k = `${{lKey}}|${{tKey}}`;
          const isHead = (lKey === pf.location && tKey === pf.time);
          const mv = metricVals(r, mode);
          if (!mv) {{
            html += `<td class="na" data-k="${{k}}">&mdash;</td>`;
          }} else {{
            html += `<td class="${{isHead ? "head" : ""}}" data-k="${{k}}" title="${{cellTooltip(r)}}"><span class="c">${{f4(mv.b)}}${{st(mv.p)}}</span><span class="s">(${{f4(mv.se)}})</span></td>`;
          }}
        }});
        html += `</tr>`;
      }});
      html += `</tbody>`;
    }}
    el.innerHTML = html;
  }});

  // Synced cross-table hover highlighting between Sales & Rentals grids
  const sTbl = document.getElementById(`${{tablePrefix}}-Sales`);
  const rTbl = document.getElementById(`${{tablePrefix}}-Rentals`);
  [sTbl, rTbl].forEach(tbl => {{
    tbl.onmouseover = e => {{
      const td = e.target.closest("td[data-k]");
      if (!td) return;
      const k = td.dataset.k;
      [sTbl, rTbl].forEach(t => t.querySelectorAll("td.hl").forEach(x => x.classList.remove("hl")));
      [sTbl, rTbl].forEach(t => t.querySelectorAll(`td[data-k="${{CSS.escape(k)}}"]`).forEach(x => x.classList.add("hl")));
    }};
    tbl.onmouseleave = () => {{
      [sTbl, rTbl].forEach(t => t.querySelectorAll("td.hl").forEach(x => x.classList.remove("hl")));
    }};
  }});
}}

function renderIdea1FE() {{
  const tr = STATE.trend === "true";
  const des = STATE.i1_fe_design;
  const rawDef = STATE.i1_fe_def;
  const isIDW = rawDef.startsWith("idw");
  document.querySelectorAll("#i1-fe-rad-grp button").forEach(b => {{
    b.disabled = isIDW && parseInt(b.dataset.val, 10) < 250;
  }});
  if (isIDW && parseInt(STATE.i1_fe_rad, 10) < 250) {{
    STATE.i1_fe_rad = "1000";
    syncToggleUI("i1_fe_rad", "1000");
  }}
  const rad = parseInt(STATE.i1_fe_rad, 10);
  const defn = isIDW ? "idw" : rawDef;
  const mode = rawDef === "idw_up" ? "idw_up" : (rawDef === "idw_down" ? "idw_down" : "default");

  const lookup = (mkt, loc, time) => DATA.idea1_did.find(r =>
    r.design === des && r.market === mkt && r.definition === defn && r.radius_m === rad &&
    r.trend === tr && r.location === loc && r.time === time
  );
  renderFEGrid("i1-grid", des, lookup, mode);
}}

// ============================================================================
// IDEA 2 RENDERING
// ============================================================================
function renderIdea2Headline() {{
  const tr = STATE.trend === "true";
  const pfA = prefFilter("across"), pfW = prefFilter("within");

  const getRow = des => (mkt, bandId, splitId) => {{
    const pf = des === "across" ? pfA : pfW;
    return DATA.idea2_did.find(r =>
      r.design === des && r.market === mkt && r.band_id === bandId && r.split_id === splitId &&
      r.trend === tr && r.location === pf.location && r.time === pf.time
    );
  }};

  drawForestSVG(document.getElementById("i2-plot-across"), I2_BANDS, I2_SPLITS, getRow("across"), m => getBench("across", m, tr), 144);
  drawForestSVG(document.getElementById("i2-plot-within"), I2_BANDS, I2_SPLITS, getRow("within"), m => getBench("within", m, tr), 144);

  // Two clean 8-column summary tables (Across & Within) across all 4 CSO splits
  [["across", "i2-summary-across", "Across-Property (LSOA + Dist &times; Yr + Qtr)"],
   ["within", "i2-summary-within", "Within-Property (Prop + LSOA &times; Yr + Qtr)"]].forEach(([des, tid, title]) => {{
    let html = `<caption>${{title}} &mdash; NearRiver &times; log(Articles) Across CSO Splits (${{tr ? "Linear Trend Included" : "No Linear Trend"}})</caption>
      <thead>
        <tr class="group">
          <th class="left" rowspan="2">River Distance Band</th>
          <th colspan="4">House Sales (2014–2024)</th>
          <th colspan="4">House Rentals (2014–2023)</th>
        </tr>
        <tr>
          <th>All</th><th>CSO &le;2km</th><th>CSO &gt;2km</th><th>CSO &gt;5km</th>
          <th>All</th><th>CSO &le;2km</th><th>CSO &gt;2km</th><th>CSO &gt;5km</th>
        </tr>
      </thead><tbody>`;
    ["Contiguous", "Donut"].forEach(tp => {{
      html += `<tr class="panel-row"><td colspan="9">${{tp}} river-distance bands</td></tr>`;
      I2_BANDS.filter(b => b.type === tp).forEach(b => {{
        const cells = [];
        ["Sales", "Rentals"].forEach(mkt => {{
          I2_SPLITS.forEach(sp => cells.push(stdCell(getRow(des)(mkt, b.id, sp.id))));
        }});
        html += `<tr><th>${{b.label}}</th>${{cells.join("")}}</tr>`;
      }});
    }});
    html += `</tbody>`;
    document.getElementById(tid).innerHTML = html;
  }});
}}

function renderIdea2ES() {{
  const band = STATE.i2_es_band, sp = STATE.i2_es_split;
  const f = (des, mkt) => DATA.idea2_es.filter(r => r.design === des && r.market === mkt && r.band_id === band && r.split_id === sp);
  drawEventStudySVG("i2-es-across", "i2-es-meta-across", f("across", "Sales"), f("across", "Rentals"));
  drawEventStudySVG("i2-es-within", "i2-es-meta-within", f("within", "Sales"), f("within", "Rentals"));
}}

function renderIdea2FE() {{
  const tr = STATE.trend === "true";
  const des = STATE.i2_fe_design, sp = STATE.i2_fe_split, band = STATE.i2_fe_band;
  const lookup = (mkt, loc, time) => DATA.idea2_did.find(r =>
    r.design === des && r.market === mkt && r.split_id === sp && r.band_id === band &&
    r.trend === tr && r.location === loc && r.time === time
  );
  renderFEGrid("i2-grid", des, lookup, "default");
}}

// ============================================================================
// UI WIRING
// ============================================================================
function syncToggleUI(group, val) {{
  const grp = document.querySelector(`.toggle[data-group="${{group}}"]`);
  if (!grp) return;
  grp.querySelectorAll("button").forEach(b => b.classList.toggle("on", b.dataset.val === val));
}}

function renderAll() {{
  renderSnapshot();
  renderIdea1Headline();
  renderIdea1IDW();
  renderIdea1ES();
  renderIdea1FE();
  renderIdea2Headline();
  renderIdea2ES();
  renderIdea2FE();
}}

// Tab switching
document.querySelectorAll(".tab-btn").forEach(btn => {{
  btn.addEventListener("click", () => {{
    const tab = btn.dataset.tab;
    STATE.tab = tab;
    document.querySelectorAll(".tab-btn").forEach(b => {{
      const on = b.dataset.tab === tab;
      b.classList.toggle("on", on);
      b.setAttribute("aria-selected", on ? "true" : "false");
    }});
    document.querySelectorAll(".tab-panel").forEach(p => p.classList.toggle("on", p.id === `panel-${{tab}}`));
    const jl = document.getElementById("jump-links");
    jl.innerHTML = tab === "idea1"
      ? '<a href="#i1-headline">Headline &amp; Decay</a><a href="#i1-idw">Inverse Distance</a><a href="#i1-es">Event Studies</a><a href="#i1-fe">2D FE Grid</a>'
      : '<a href="#i2-headline">Headline &amp; Splits</a><a href="#i2-es">Event Studies</a><a href="#i2-fe">2D FE Grid</a>';
  }});
}});

// Toggle buttons
document.querySelectorAll(".toggle").forEach(grp => {{
  const key = grp.dataset.group;
  grp.querySelectorAll("button").forEach(btn => {{
    btn.addEventListener("click", () => {{
      if (btn.disabled) return;
      STATE[key] = btn.dataset.val;
      syncToggleUI(key, btn.dataset.val);
      if (key === "trend") renderAll();
      else if (key === "i1_share_y") renderIdea1Headline();
      else if (key.startsWith("i1_es")) renderIdea1ES();
      else if (key.startsWith("i1_fe")) renderIdea1FE();
      else if (key.startsWith("i2_es")) renderIdea2ES();
      else if (key.startsWith("i2_fe")) renderIdea2FE();
    }});
  }});
}});

renderAll();
</script>
</body>
</html>
"""

OUT_HTML.write_text(html, encoding="utf-8")
print(
    f"Wrote {OUT_HTML} ({OUT_HTML.stat().st_size:,} bytes) | "
    f"Idea1 did={len(idea1_did)} es={len(idea1_es)} | "
    f"Idea2 did={len(idea2_did)} es={len(idea2_es)} | "
    f"Benchmarks={len(benchmarks)}"
)
