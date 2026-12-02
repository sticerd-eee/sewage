"""Build the public-attention fixed-effects specifications page from results/*.json."""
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
h1 {{ font-size: 22px; font-weight: 600; letter-spacing: -0.01em; margin: 0 0 6px; }}
h2 {{ font-size: 15px; font-weight: 600; margin: 72px 0 12px; }}
h2.first {{ margin-top: 32px; }}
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
.grids {{ display: grid; grid-template-columns: 1fr 1fr; gap: 40px; }}
@media (max-width: 900px) {{ .grids {{ grid-template-columns: 1fr; }} }}
table {{ border-collapse: collapse; width: 100%; }}
caption {{ text-align: left; font-weight: 600; padding: 0 0 8px; }}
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

<h2 class="first">Specifications</h2>

<div class="spec">
<p>Across properties:</p>
$$\\log p_{{it}} = \\alpha + \\beta_1\\,\\mathrm{{Near}}_i + \\beta_2\\,(\\mathrm{{Near}}_i \\times A_t) + \\rho\\,(\\mathrm{{Near}}_i \\times \\tau_t) + \\eta\\,A_t + \\kappa\\,\\tau_t + \\boldsymbol{{X}}_i'\\gamma + \\delta_{{\\ell(i)}} + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
<p>Within properties:</p>
$$\\log p_{{it}} = \\alpha_i + \\beta_2\\,(\\mathrm{{Near}}_i \\times A_t) + \\rho\\,(\\mathrm{{Near}}_i \\times \\tau_t) + \\eta\\,A_t + \\kappa\\,\\tau_t + \\delta_{{a(i)\\,y(t)}} + \\lambda_{{q(t)}} + \\lambda_t + \\varepsilon_{{it}}$$
<ul>
  <li>\\(p_{{it}}\\): sale price or weekly asking rent of property \\(i\\) in year-quarter \\(t\\)</li>
  <li>\\(\\mathrm{{Near}}_i\\): 1 if the nearest storm overflow is within 500m, 0 if it is 1km–2km away</li>
  <li>\\(A_t\\): log cumulative UK media articles on sewage spills, from March 1989 to the end of the year-quarter before \\(t\\)</li>
  <li>\\(\\tau_t\\): trend in years since 2022 Q3, the Google Trends peak (\\(\\mathrm{{Near}}_i \\times \\tau_t\\) is the Near trend, included or excluded with the buttons)</li>
  <li>\\(\\eta\\,A_t\\), \\(\\kappa\\,\\tau_t\\): main effects of attention and the trend, included wherever the fixed effects do not absorb them (\\(\\kappa\\,\\tau_t\\) only with the Near trend)</li>
  <li>\\(\\boldsymbol{{X}}_i\\): property characteristics (type, tenure, new build status, bedrooms, and bathrooms)</li>
  <li>\\(\\alpha_i\\): property fixed effects</li>
  <li>\\(\\delta_{{\\ell(i)}}\\): location fixed effects, where \\(\\ell(i)\\) is the district, MSOA, or LSOA of property \\(i\\)</li>
  <li>\\(\\delta_{{a(i)\\,y(t)}}\\): area-by-year fixed effects, where \\(y(t)\\) is the year of \\(t\\) and \\(a(i)\\) is the district, MSOA, or LSOA of property \\(i\\), or the whole sample for year fixed effects</li>
  <li>\\(\\lambda_{{q(t)}}\\): calendar-quarter fixed effects, one for each quarter of the year (1–4)</li>
  <li>\\(\\lambda_t\\): year-quarter fixed effects, one for each quarter of each year</li>
</ul>
</div>

<h2>Across properties: how the estimate moves with location and time fixed effects</h2>

<div class="intro">
  <p>The tables can be read as follows:</p>
  <ul>
    <li>Each cell reports the estimate of \\(\\beta_2\\) from a separate regression with only the fixed effects named by its column and row. Columns vary the location fixed effects \\(\\delta_{{\\ell(i)}}\\), while rows vary the year or area-by-year fixed effects \\(\\delta_{{a(i)\\,y(t)}}\\) and add \\(\\lambda_{{q(t)}}\\) or \\(\\lambda_t\\).</li>
    <li>Each cell reports three statistics:
      <ol>
        <li>The estimated coefficient \\(\\hat{{\\beta}}_2\\).</li>
        <li>Its standard error (in parentheses), with the estimation method selectable using the buttons.</li>
        <li>The share of the variance of \\(\\mathrm{{Near}}_i \\times A_t\\) left after absorbing the cell's fixed effects [in square brackets]. It does not remove the other regressors, so it is not comparable across cells.</li>
      </ol>
    </li>
    <li>An area-by-year effect absorbs location effects at its level or coarser, so those regressions appear under the area's column and coarser columns are empty.</li>
    <li>Hovering over a cell shows the number of observations and how many are in mixed cells, meaning that each of their location and area-by-year cells contains both near and far observations. Without district, MSOA, or LSOA fixed effects, every observation counts as mixed.</li>
    <li>Outlined cells are the specifications on the slides, outlined when the Near trend is included. The slide table's columns without fixed effects omit \\(\\kappa\\,\\tau_t\\), so no cell reproduces them.</li>
  </ul>
</div>

{controls("cross")}

<div class="notes">
  <p>Sample: properties whose nearest storm overflow is within 500m or 1km–2km away, 2014–2024 (sales) / 2014–2023 (rentals). Dependent variable: log price (sales) or log weekly rent (rentals). Property characteristics: type, new build status, and tenure (sales) / type, bedrooms, and bathrooms (rentals). N varies across cells because each regression drops the observations that its fixed effects fit perfectly. SEs in parentheses, selected with the buttons: Conley (1km cutoff), clustered by MSOA or LSOA, or heteroskedasticity-robust (HC1). *** p&lt;0.01, ** p&lt;0.05, * p&lt;0.1.</p>
</div>

<h2>Within properties: how the estimate moves with area-by-year and within-year fixed effects</h2>

<div class="intro">
  <p>The tables can be read as follows:</p>
  <ul>
    <li>Each cell reports the estimate of \\(\\beta_2\\) from a separate regression with property fixed effects \\(\\alpha_i\\) and only the other fixed effects named by its column and row. Columns vary the year or area-by-year fixed effects \\(\\delta_{{a(i)\\,y(t)}}\\), while rows add \\(\\lambda_{{q(t)}}\\) or \\(\\lambda_t\\).</li>
    <li>Each cell reports the same three statistics as the across-property tables, and outlined cells are again the specifications on the slides.</li>
    <li>Hovering over a cell shows the numbers of observations and properties, and how many of each are in mixed cells, meaning that their area-by-year cell contains both near and far observations. In the Year FE column, every observation counts as mixed.</li>
  </ul>
</div>

{controls("repeat")}

<div class="notes">
  <p>Sample: properties sold at least twice in 1995–2024 (sales) / let at least twice in 2014–2023 (rentals), with no observed change in characteristics, whose nearest storm overflow is within 500m or 1km–2km away. The sample keeps the observations of a fit with property, year-quarter, MSOA-by-year, and type-by-year-quarter fixed effects. Dependent variable: log price (sales) or log weekly rent (rentals). N varies across cells because each regression then drops the observations that its own fixed effects fit perfectly. SEs in parentheses, selected with the buttons: Conley (1km cutoff), clustered by MSOA or LSOA, or heteroskedasticity-robust (HC1). *** p&lt;0.01, ** p&lt;0.05, * p&lt;0.1.</p>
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
    slide: new Set(["MSOA|Year-quarter", "LSOA|Year-quarter", "LSOA|District x year + year-quarter"])
  }},
  repeat: {{
    corner: "Within-year FE",
    cols: [["Year", "Year FE"], ["District x year", "District × year FE"], ["MSOA x year", "MSOA × year FE"], ["LSOA x year", "LSOA × year FE"]],
    rows: [["None", "None"], ["Calendar quarter", "Calendar quarter"], ["Year-quarter", "Year-quarter"]],
    sep: new Set(),
    slide: new Set(["MSOA x year|Year-quarter", "LSOA x year|Year-quarter"])
  }}
}};
const LEVEL = {{None: 0, District: 1, MSOA: 2, LSOA: 3}};
let se = "conley", tr = true;
const st = p => p < 0.01 ? "***" : p < 0.05 ? "**" : p < 0.1 ? "*" : "";
const f4 = x => (x < 0 ? "−" : "") + Math.abs(x).toFixed(4);
const n0 = x => x.toLocaleString("en-GB");
const pct = (a, b) => (100 * a / b).toFixed(1) + "%";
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
  let s = `N = ${{n0(r.n)}}\\nObservations in mixed cells: ${{n0(r.n_mixed)}} (${{pct(r.n_mixed, r.n)}})`;
  if (r.properties != null) s += `\\nProperties = ${{n0(r.properties)}}\\nProperties in mixed cells: ${{n0(r.properties_mixed)}} (${{pct(r.properties_mixed, r.properties)}})`;
  if (r.dropped) s += `\\nMain effects absorbed by the fixed effects: ${{r.dropped}}`;
  return s;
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
        const head = tr && D.slide.has(`${{l}}|${{t}}`) ? " head" : "";
        h += `<td class="k${{head}}" data-k="${{design}}|${{l}}|${{t}}" title="${{tip(r)}}">` +
          `<span class="c">${{f4(r.coef)}}${{st(r["p_" + se])}}</span>` +
          `<span class="s">(${{r["se_" + se].toFixed(4)}})</span>` +
          `<span class="v">[${{(100 * r.share_var_left).toFixed(1)}}%]</span></td>`;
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
