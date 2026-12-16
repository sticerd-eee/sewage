"""Build the public-attention fixed-effects specifications page from results/*.json.

The page is written next to this folder, as <folder name>.html.
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
rows = []
for name in ["cross_sales", "cross_rentals", "repeat_sales", "repeat_rentals"]:
    path = HERE / "results" / f"{name}.json"
    if path.exists():
        rows += json.loads(path.read_text())


def controls(design):
    return f"""<div class="bar">
  <span>Standard errors</span>
  <span class="toggle" role="group" aria-label="Standard errors">
    <button type="button" data-se="conley" class="on">Conley (1km)</button>
    <button type="button" data-se="msoa">MSOA clustered</button>
    <button type="button" data-se="lsoa">LSOA clustered</button>
    <button type="button" data-se="robust">Heteroskedasticity-robust</button>
  </span>
  <span>Near trend</span>
  <span class="toggle" role="group" aria-label="Near trend">
    <button type="button" data-tr="1" class="on">Included</button>
    <button type="button" data-tr="0">Excluded</button>
  </span>
  <span class="key"><i></i> Slide specification</span>
  <span class="key hed"><i></i> Hedonic FEs</span>
</div>

<div class="grids">
  <table class="grid" id="t-{design}-Sales"></table>
  <table class="grid" id="t-{design}-Rentals"></table>
</div>"""


html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Public attention estimates under alternative fixed effects</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/katex@0.16.11/dist/katex.min.css">
<script defer src="https://cdn.jsdelivr.net/npm/katex@0.16.11/dist/katex.min.js"></script>
<script defer src="https://cdn.jsdelivr.net/npm/katex@0.16.11/dist/contrib/auto-render.min.js" onload="renderMathInElement(document.body, {{delimiters: [{{left: '$$', right: '$$', display: true}}, {{left: '\\\\(', right: '\\\\)', display: false}}]}})"></script>
<style>
:root {{
  --ink: #1d1f23; --muted: #6b7078; --faint: #9aa0a8; --rule: #e3e5e8;
  --bg: #ffffff; --hover: #f3f5f8; --accent: #2f5d8a;
}}
* {{ box-sizing: border-box; }}
body {{ margin: 0; background: var(--bg); color: var(--ink);
  font: 14px/1.45 -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
  font-variant-numeric: tabular-nums; }}
main {{ max-width: 1240px; margin: 0 auto; padding: 48px 24px 72px; }}
h1 {{ font-size: 24px; font-weight: 600; letter-spacing: -0.01em; margin: 0 0 6px; }}
h2 {{ font-size: 18px; font-weight: 600; margin: 72px 0 14px; }}
h2.first {{ margin-top: 32px; }}
.toc {{ display: flex; flex-direction: column; gap: 3px; margin: 12px 0 0; }}
.toc a {{ color: var(--accent); text-decoration: none; }}
.toc a:hover {{ text-decoration: underline; }}
h3 {{ font-size: 15px; font-weight: 600; margin: 32px 0 12px; }}
h2 + h3 {{ margin-top: 0; }}
.intro {{ margin: 0 0 20px; max-width: 900px; }}
.intro p {{ margin: 0 0 6px; }}
.intro ul {{ margin: 0; padding-left: 20px; }}
.intro li {{ margin: 0 0 6px; }}
.intro ol, .intro li ul {{ margin: 6px 0 0; padding-left: 22px; }}
.intro ol li {{ margin: 0 0 2px; }}
.bar {{ display: flex; flex-wrap: wrap; align-items: center; gap: 18px; margin: 0 0 18px; color: var(--muted); font-size: 13px; }}
.toggle {{ display: inline-flex; border: 1px solid var(--rule); border-radius: 6px; overflow: hidden; }}
.toggle button {{ font: inherit; border: 0; background: none; padding: 5px 12px; color: var(--muted); cursor: pointer; }}
.toggle button.on {{ background: var(--ink); color: #fff; }}
.key {{ display: inline-flex; align-items: center; gap: 6px; }}
.key i {{ width: 14px; height: 10px; border: 1.5px solid var(--accent); border-radius: 2px; display: inline-block; }}
.key.hed i {{ border-color: #b3261e; }}
.grids {{ display: grid; grid-template-columns: 1fr 1fr; gap: 40px; }}
@media (max-width: 900px) {{ .grids {{ grid-template-columns: 1fr; }} }}
table {{ border-collapse: collapse; width: 100%; }}
caption {{ text-align: left; font-weight: 600; font-size: 14.5px; padding: 0 0 8px; }}
thead th {{ font-weight: 500; color: var(--muted); font-size: 12px; text-align: center; padding: 6px 4px; border-bottom: 1px solid var(--ink); }}
thead th.corner {{ text-align: left; }}
tbody th {{ text-align: left; font-weight: 400; color: var(--ink); padding: 8px 8px 8px 0; white-space: nowrap; font-size: 13px; }}
tbody td {{ text-align: center; padding: 7px 4px; }}
tbody tr {{ border-bottom: 1px solid var(--rule); }}
tbody tr.sep {{ border-top: 1.5px solid #8a9099; }}
tbody tr.sep > * {{ padding-top: 14px; border-top: 1.5px solid #8a9099; }}
td .c {{ display: block; }}
td .s {{ display: block; color: var(--muted); font-size: 12px; }}
td .v {{ display: block; color: var(--faint); font-size: 11px; margin-top: 1px; white-space: nowrap; }}
td.na {{ color: var(--faint); }}
td.hl, td.hl.head {{ background: var(--hover); }}
td.head {{ box-shadow: inset 0 0 0 1.5px var(--accent); border-radius: 3px; }}
td.hed {{ box-shadow: inset 0 0 0 1.5px #b3261e; border-radius: 3px; }}
td.head.hed {{ box-shadow: inset 0 0 0 1.5px var(--accent), inset 0 0 0 3.5px #b3261e; }}
td.k {{ position: relative; }}
td .n {{ position: absolute; top: 2px; right: 4px; font-size: 10px; color: var(--accent); }}
td .n.r {{ color: #b3261e; }}
.grid td:not(.na) {{ cursor: default; }}
.notes {{ color: var(--muted); font-size: 12.5px; margin-top: 22px; max-width: 900px; }}
.notes p {{ margin: 0 0 6px; }}
.spec {{ margin: 0 0 28px; max-width: 900px; }}
.spec .katex-display {{ margin: 0 0 16px; font-size: 1.08em; }}
.spec ul {{ margin: 0; padding: 0; list-style: none; }}
.spec li {{ position: relative; padding: 3px 0 3px 18px; }}
.spec li::before {{ content: "–"; position: absolute; left: 0; color: var(--muted); }}
</style>
</head>
<body>
<main>
<h1>Public attention estimates under alternative fixed effects</h1>

<nav class="toc" aria-label="Contents">
  <a href="#across">1. Across Properties</a>
  <a href="#within">2. Within Properties</a>
</nav>

<h2 class="first" id="across">1. Across Properties</h2>

<h3>Specification</h3>

<div class="spec">
$$\\log p_{{it}} = \\alpha + \\beta_1\\,\\mathrm{{Near}}_i + \\beta_2\\,(\\mathrm{{Near}}_i \\times A_t) + \\rho\\,(\\mathrm{{Near}}_i \\times t) + \\boldsymbol{{X}}_i'\\gamma + \\delta_{{\\ell(i)}} + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
<ul>
  <li>\\(p_{{it}}\\): sale price or weekly asking rent of property \\(i\\) in year-quarter \\(t\\)</li>
  <li>\\(\\mathrm{{Near}}_i\\): near (0–500m) vs. far (1,000–2,000m) from the nearest overflow</li>
  <li>\\(A_t\\): log cumulative LexisNexis articles on sewage spills from March 1989 to the quarter before the transaction</li>
  <li>\\(\\rho\\): quarterly linear trend in the near–far price gap</li>
  <li>\\(\\boldsymbol{{X}}_i\\): property characteristics</li>
  <li>\\(\\delta_{{\\ell(i)}}\\): location fixed effects, where \\(\\ell(i)\\) is the district, MSOA, or LSOA of property \\(i\\)</li>
  <li>\\(\\delta_{{a(i)\\,y(t)}}\\): year fixed effects, or area-by-year fixed effects where \\(a(i)\\) is the district, MSOA, or LSOA of property \\(i\\)</li>
  <li>\\(\\lambda_{{q(t)}}\\): calendar-quarter fixed effects</li>
  <li>\\(\\lambda_t\\): year-quarter fixed effects</li>
</ul>
</div>

<h3>Regression Tables</h3>

<div class="intro">
  <p>The tables can be read as follows:</p>
  <ul>
    <li>Each cell reports the estimate of \\(\\beta_2\\) from a separate regression with only the fixed effects named by its column and row. Columns vary the location fixed effects \\(\\delta_{{\\ell(i)}}\\), while rows vary the year or area-by-year fixed effects \\(\\delta_{{a(i)\\,y(t)}}\\) and add \\(\\lambda_{{q(t)}}\\) or \\(\\lambda_t\\).</li>
    <li>Each cell reports three statistics:
      <ol>
        <li>The estimated coefficient \\(\\hat{{\\beta}}_2\\).</li>
        <li>Its standard error (in parentheses), with the estimation method selectable using the buttons.</li>
        <li>The share of identifying variation in \\(\\mathrm{{Near}}_i \\times A_t\\) retained [in square brackets], relative to the specification without time or location fixed effects (100%). Identifying variation is measured by the residual sum of squares of the interaction term after partialling out all other regressors and the fixed effects. It stays close to 100% without area-by-year fixed effects, because location and national time fixed effects remove almost none of this variation.</li>
      </ol>
    </li>
    <li>Blue outlines indicate the slide specifications; red outlines indicate their counterparts with calendar-quarter rather than year-quarter fixed effects, as in the hedonic tables. Numbers refer to the corresponding slide table columns.</li>
    <li>Hovering over a cell provides five statistics on the size of the estimation sample and the distribution of identifying variation:
      <ul>
        <li>Number of observations in the estimation sample.</li>
        <li>Number of distinct properties in the estimation sample.</li>
        <li>Effective number of properties, calculated as \\(1/\\sum_i s_i^2\\), where \\(s_i\\) is property \\(i\\)’s share of the residual sum of squares. It equals the total number of properties when identifying variation is equally distributed across them and decreases as this variation becomes concentrated among fewer properties.</li>
        <li>Number of properties accounting for 80% of identifying variation, defined as the smallest number whose combined share of the residual sum of squares reaches or exceeds 80%.</li>
        <li>Share of identifying variation from observations whose location and area-by-year fixed-effect groups, where included, each contain both near and far properties.</li>
      </ul>
    </li>
  </ul>
</div>

{controls("cross")}

<div class="notes">
  <p>Sample: properties whose nearest storm overflow is within 500m or 1km–2km away, 2014–2024 (sales) / 2014–2023 (rentals). Dependent variable: log price (sales) or log weekly rent (rentals). Property characteristics: type, new build status, and tenure (sales) / type, bedrooms, and bathrooms (rentals). The main effects of \\(A_t\\) and \\(t\\) are included where the fixed effects do not absorb them. N varies across cells because each regression drops the observations that its fixed effects fit perfectly. SEs in parentheses, selected with the buttons: Conley (1km cutoff), clustered by MSOA or LSOA, or heteroskedasticity-robust (HC1). *** p&lt;0.01, ** p&lt;0.05, * p&lt;0.1.</p>
</div>

<h2 id="within">2. Within Properties</h2>

<h3>Specification</h3>

<div class="spec">
$$\\log p_{{it}} = \\alpha_i + \\beta_2\\,(\\mathrm{{Near}}_i \\times A_t) + \\rho\\,(\\mathrm{{Near}}_i \\times t) + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
<ul>
  <li>\\(p_{{it}}\\): sale price or weekly asking rent of property \\(i\\) in year-quarter \\(t\\)</li>
  <li>\\(\\mathrm{{Near}}_i\\): near (0–500m) vs. far (1,000–2,000m) from the nearest overflow</li>
  <li>\\(A_t\\): log cumulative LexisNexis articles on sewage spills from March 1989 to the quarter before the transaction</li>
  <li>\\(\\rho\\): quarterly linear trend in the near–far price gap</li>
  <li>\\(\\alpha_i\\): property fixed effects</li>
  <li>\\(\\delta_{{a(i)\\,y(t)}}\\): year fixed effects, or area-by-year fixed effects where \\(a(i)\\) is the district, MSOA, or LSOA of property \\(i\\)</li>
  <li>\\(\\lambda_{{q(t)}}\\): calendar-quarter fixed effects</li>
  <li>\\(\\lambda_t\\): year-quarter fixed effects</li>
</ul>
</div>

<h3>Regression Tables</h3>

<div class="intro">
  <p>The tables can be read as follows:</p>
  <ul>
    <li>Each cell reports the estimate of \\(\\beta_2\\) from a separate regression with property fixed effects \\(\\alpha_i\\) and only the other fixed effects named by its column and row. Columns vary the year or area-by-year fixed effects \\(\\delta_{{a(i)\\,y(t)}}\\), while rows add \\(\\lambda_{{q(t)}}\\) or \\(\\lambda_t\\).</li>
    <li>The statistics, outlines, column numbers, and hover text are as in the across-property tables.</li>
    <li>The share of identifying variation retained is relative to the specification with only property and year fixed effects.</li>
  </ul>
</div>

{controls("repeat")}

<div class="notes">
  <p>Sample: properties sold at least twice in 1995–2024 (sales) / let at least twice in 2014–2023 (rentals), with no observed change in characteristics, whose nearest storm overflow is within 500m or 1km–2km away. The sample keeps the observations of a fit with property, year-quarter, MSOA-by-year, and type-by-year-quarter fixed effects. Dependent variable: log price (sales) or log weekly rent (rentals). The main effects of \\(A_t\\) and \\(t\\) are included where the fixed effects do not absorb them. N varies across cells because each regression then drops the observations that its own fixed effects fit perfectly. SEs in parentheses, selected with the buttons: Conley (1km cutoff), clustered by MSOA or LSOA, or heteroskedasticity-robust (HC1). *** p&lt;0.01, ** p&lt;0.05, * p&lt;0.1.</p>
</div>

</main>

<script>
const DATA = {json.dumps(rows)};
const DESIGNS = {{
  cross: {{
    corner: "Time FE",
    cols: [["None", "No location FE"], ["District", "District FE"], ["MSOA", "MSOA FE"], ["LSOA", "LSOA FE"]],
    rows: [
      ["None", "None"], ["Year", "Year"], ["Year + calendar quarter", "Year +<br>calendar quarter"], ["Year-quarter", "Year-quarter"],
      ["District x year", "District × year"], ["District x year + calendar quarter", "District × year +<br>calendar quarter"],
      ["District x year + year-quarter", "District × year +<br>year-quarter"],
      ["MSOA x year + calendar quarter", "MSOA × year +<br>calendar quarter"], ["MSOA x year + year-quarter", "MSOA × year +<br>year-quarter"],
      ["LSOA x year + calendar quarter", "LSOA × year +<br>calendar quarter"], ["LSOA x year + year-quarter", "LSOA × year +<br>year-quarter"]
    ],
    sep: new Set(["District x year", "MSOA x year + calendar quarter", "LSOA x year + calendar quarter"]),
    slide: {{
      Sales: {{"MSOA|Year-quarter": 3, "LSOA|Year-quarter": 4, "LSOA|District x year + year-quarter": 5}},
      Rentals: {{"MSOA|Year-quarter": 8, "LSOA|Year-quarter": 9, "LSOA|District x year + year-quarter": 10}}
    }},
    hedonic: {{
      Sales: {{"MSOA|Year + calendar quarter": 3, "LSOA|Year + calendar quarter": 4, "LSOA|District x year + calendar quarter": 5}},
      Rentals: {{"MSOA|Year + calendar quarter": 8, "LSOA|Year + calendar quarter": 9, "LSOA|District x year + calendar quarter": 10}}
    }}
  }},
  repeat: {{
    corner: "Within-year FE",
    cols: [["Year", "Year FE"], ["District x year", "District × year FE"], ["MSOA x year", "MSOA × year FE"], ["LSOA x year", "LSOA × year FE"]],
    rows: [["None", "None"], ["Calendar quarter", "Calendar quarter"], ["Year-quarter", "Year-quarter"]],
    sep: new Set(),
    slide: {{
      Sales: {{"MSOA x year|Year-quarter": 1, "LSOA x year|Year-quarter": 2}},
      Rentals: {{"MSOA x year|Year-quarter": 3, "LSOA x year|Year-quarter": 4}}
    }},
    hedonic: {{
      Sales: {{"MSOA x year|Calendar quarter": 1, "LSOA x year|Calendar quarter": 2}},
      Rentals: {{"MSOA x year|Calendar quarter": 3, "LSOA x year|Calendar quarter": 4}}
    }}
  }}
}};
const LEVEL = {{None: 0, District: 1, MSOA: 2, LSOA: 3}};
let se = "conley", tr = true;
const st = p => p < 0.01 ? "***" : p < 0.05 ? "**" : p < 0.1 ? "*" : "";
const f4 = x => (x < 0 ? "−" : "") + Math.abs(x).toFixed(4);
const n0 = x => x.toLocaleString("en-GB");
const pct = (a, b, d = 1) => (100 * a / b).toFixed(d) + "%";
const find = (design, panel, loc, time) => DATA.find(r => r.design === design && r.panel === panel && r.trend === tr && r.location === loc && r.time === time);

// An area x year effect absorbs coarser location effects, so its no-location-FE run is shown under the area's column.
function lookup(design, panel, l, t) {{
  if (design === "repeat") return find(design, panel, l, t);
  const area = t.split(" x ")[0];
  if (!(area in LEVEL) || area === t) return find(design, panel, l, t);
  if (LEVEL[l] < LEVEL[area]) return null;
  return find(design, panel, l === area ? "None" : l, t);
}}

function tip(r) {{
  return `Observations: ${{n0(r.n)}}\\nProperties: ${{n0(r.properties)}}` +
    `\\nEffective properties: ${{n0(Math.round(r.properties_eff))}}` +
    `\\nProperties accounting for 80% of the variation: ${{n0(r.properties_80)}}` +
    `\\nFrom areas with both near and far properties: ${{pct(r.share_mixed, 1)}}`;
}}

function render() {{
  for (const [design, D] of Object.entries(DESIGNS)) for (const panel of ["Sales", "Rentals"]) {{
    let h = `<caption>${{panel}}</caption><thead><tr><th class="corner">${{D.corner}}</th>` +
      D.cols.map(([, label]) => `<th>${{label}}</th>`).join("") + `</tr></thead><tbody>`;
    for (const [t, label] of D.rows) {{
      h += `<tr${{D.sep.has(t) ? ' class="sep"' : ""}}><th scope="row">${{label}}</th>`;
      for (const [l] of D.cols) {{
        const r = lookup(design, panel, l, t);
        if (!r) {{ h += `<td class="na">—</td>`; continue; }}
        const base = find(design, panel, design === "repeat" ? "Year" : "None", "None");
        const col = tr ? D.slide[panel][`${{l}}|${{t}}`] : undefined;
        const alt = tr ? D.hedonic[panel][`${{l}}|${{t}}`] : undefined;
        const head = (col ? " head" : "") + (alt ? " hed" : "");
        h += `<td class="k${{head}}" data-k="${{design}}|${{l}}|${{t}}" title="${{tip(r)}}">` +
          (col ? `<span class="n">(${{col}})</span>` : alt ? `<span class="n r">(${{alt}})</span>` : "") +
          `<span class="c">${{f4(r.coef)}}${{st(r["p_" + se])}}</span>` +
          `<span class="s">(${{r["se_" + se].toFixed(4)}})</span>` +
          `<span class="v">[${{pct(r.ss_resid, base.ss_resid, 2)}}]</span></td>`;
      }}
      h += `</tr>`;
    }}
    document.getElementById(`t-${{design}}-${{panel}}`).innerHTML = h + `</tbody>`;
  }}
}}
render();

document.querySelectorAll(".toggle button").forEach(b => b.addEventListener("click", () => {{
  if (b.dataset.se) se = b.dataset.se; else tr = b.dataset.tr === "1";
  const key = b.dataset.se ? "se" : "tr";
  document.querySelectorAll(`.toggle button[data-${{key}}]`).forEach(x => x.classList.toggle("on", x.dataset[key] === b.dataset[key]));
  render();
}}));
document.querySelectorAll(".grids").forEach(g => {{
  g.addEventListener("mouseover", e => {{
    const td = e.target.closest("td.k");
    document.querySelectorAll("td.hl").forEach(x => x.classList.remove("hl"));
    if (td) document.querySelectorAll(`td[data-k="${{td.dataset.k}}"]`).forEach(x => x.classList.add("hl"));
  }});
  g.addEventListener("mouseleave", () => document.querySelectorAll("td.hl").forEach(x => x.classList.remove("hl")));
}});
</script>
</body>
</html>
"""
out = HERE.parent / f"{HERE.name}.html"
out.write_text(html)
print(out)
