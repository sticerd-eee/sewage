"""Build the hedonic fixed-effects page from the three saved radius grids."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
grids = {}
for radius in (250, 500, 1000):
    filename = "fe_grid.json" if radius == 250 else f"fe_grid_{radius}m.json"
    rows = json.loads((HERE / "results" / filename).read_text())
    keys = {(r["panel"], r["controls"], r["location"], r["time"]) for r in rows}
    if radius == 250:
        reference = keys
    if len(rows) != 208 or len(keys) != len(rows) or keys != reference:
        raise ValueError(f"{filename} must contain the same 208 distinct specifications")
    grids[radius] = rows


def radius_math(tex):
    """Typeset each radius once, then switch visibility along with the tables."""
    return "".join(
        f'<span data-for-radius="{r}"{"" if r == 250 else " hidden"}>'
        f'{tex.replace("RADIUS", str(r))}</span>'
        for r in grids
    )


exposure = r"\overline{S}^{RADIUS}_{it}"
term = radius_math(r"\(" + exposure + r"\)")
equation = radius_math(
    r"$$\log p_{it} = \alpha + \beta\," + exposure +
    r" + \boldsymbol{X}_i'\gamma + \lambda_{\ell(i)} + f(t) + g_{d(i)}(t) + \varepsilon_{it}$$"
)

html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Hedonics under alternative fixed effects</title>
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
.bar {{ display: flex; flex-wrap: wrap; align-items: center; gap: 12px 20px; margin: 0 0 18px; color: var(--muted); font-size: 13px; }}
.control {{ display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }}
.toggle {{ display: inline-flex; flex-wrap: wrap; border: 1px solid var(--rule); border-radius: 6px; overflow: hidden; }}
.toggle button {{ font: inherit; border: 0; background: none; padding: 5px 12px; color: var(--muted); cursor: pointer; }}
.toggle button.on {{ background: var(--ink); color: #fff; }}
.key {{ display: inline-flex; align-items: center; gap: 6px; }}
.key i {{ width: 14px; height: 10px; border: 1.5px solid var(--accent); border-radius: 2px; display: inline-block; }}
.grids {{ display: grid; grid-template-columns: 1fr 1fr; gap: 40px; }}
@media (max-width: 1080px) {{ .grids {{ grid-template-columns: 1fr; overflow-x: auto; }} }}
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
tbody tr:has(.head) td {{ padding-top: 16px; }}
td.k {{ position: relative; }}
td .n {{ position: absolute; top: 2px; right: 4px; font-size: 10px; color: var(--accent); }}
.grid td:not(.na) {{ cursor: default; }}
.notes {{ color: var(--muted); font-size: 12.5px; margin-top: 22px; max-width: 900px; }}
.notes p {{ margin: 0 0 6px; }}
.spec {{ margin: 0 0 28px; max-width: 900px; }}
.spec .katex-display {{ margin: 0 0 16px; font-size: 1.08em; overflow-x: auto; }}
.spec ul {{ margin: 0; padding: 0; list-style: none; }}
.spec li {{ position: relative; padding: 3px 0 3px 18px; }}
.spec li::before {{ content: "–"; position: absolute; left: 0; color: var(--muted); }}
</style>
</head>
<body>
<main>
<h1>Hedonics under alternative fixed effects</h1>

<nav class="toc" aria-label="Contents">
  <a href="#across">1. Headline Hedonics</a>
</nav>

<h2 class="first" id="across">1. Headline Hedonics</h2>

<h3 id="specification">Specification</h3>

<div class="spec">
{equation}
<ul>
  <li>\\(p_{{it}}\\): sale price or weekly asking rent for transaction \\(i\\) on date \\(t\\)</li>
  <li>{term} measures average weekly spill events within <span class="radius">250</span> m from January 2021 to the transaction date.</li>
  <li>\\(\\boldsymbol{{X}}_i\\): property characteristics</li>
  <li>\\(\\lambda_{{\\ell(i)}}\\): location fixed effects, where \\(\\ell(i)\\) is the district, MSOA, or LSOA of property \\(i\\)</li>
  <li>\\(f(t)\\): common time controls (linear trend, time fixed effects, or a combination of both)</li>
  <li>\\(g_{{d(i)}}(t)\\): location-by-time fixed effects, where \\(d(i)\\) is the district or MSOA of property \\(i\\)</li>
</ul>
</div>

<h3 id="tables">Regression Tables</h3>

<div class="intro">
  <p>The selected radius determines which properties enter the sample and which overflows count towards each property's exposure.</p>
  <ul>
    <li>Each cell reports the estimate of \\(\\beta\\) from a separate regression. Columns vary the location fixed effects \\(\\lambda_{{\\ell(i)}}\\), while rows vary the common time controls \\(f(t)\\) and location-by-time fixed effects \\(g_{{d(i)}}(t)\\).</li>
    <li>Each cell reports three statistics:
      <ol>
        <li>The estimated coefficient \\(\\hat{{\\beta}}\\).</li>
        <li>Its standard error (in parentheses), with the estimation method selectable using the buttons.</li>
        <li>The share of identifying variation in {term} retained [in square brackets], relative to the specification without time controls or location fixed effects for the same radius, market and property characteristics setting (100%). Identifying variation is measured by the residual sum of squares of weekly spill exposure after partialling out all other regressors and the fixed effects.</li>
      </ol>
    </li>
    <li>Blue outlines mark the specifications used in the 250 m slide table. The numbers refer to its columns at every radius.</li>
    <li>Hovering over a cell provides five statistics on the size of the estimation sample and the distribution of identifying variation:
      <ul>
        <li>Number of observations in the estimation sample.</li>
        <li>Number of distinct properties in the estimation sample.</li>
        <li>Effective number of properties, calculated as \\(1/\\sum_i s_i^2\\), where \\(s_i\\) is property \\(i\\)’s share of the residual sum of squares. It equals the total number of properties when identifying variation is equally distributed across them and decreases as this variation becomes concentrated among fewer properties.</li>
        <li>Number of properties accounting for 80% of identifying variation, defined as the smallest number whose combined share of the residual sum of squares reaches or exceeds 80%.</li>
        <li>Share of identifying variation from observations whose location and area-by-time fixed-effect groups, where included, each contain properties with zero spill exposure and properties with positive spill exposure.</li>
      </ul>
    </li>
  </ul>
</div>

<div class="bar">
  <div class="control">Radius
    <span class="toggle" role="group" aria-label="Radius">
      <button type="button" data-radius="250" class="on" aria-pressed="true">250 m</button>
      <button type="button" data-radius="500" aria-pressed="false">500 m</button>
      <button type="button" data-radius="1000" aria-pressed="false">1000 m</button>
    </span>
  </div>
  <div class="control">Standard errors
    <span class="toggle" role="group" aria-label="Standard errors">
      <button type="button" data-se="conley" class="on" aria-pressed="true">Conley (1km)</button>
      <button type="button" data-se="msoa" aria-pressed="false">MSOA clustered</button>
      <button type="button" data-se="lsoa" aria-pressed="false">LSOA clustered</button>
      <button type="button" data-se="robust" aria-pressed="false">Heteroskedasticity-robust</button>
    </span>
  </div>
  <div class="control">Property characteristics
    <span class="toggle ctl" role="group" aria-label="Property characteristics">
      <button type="button" data-ctl="1" class="on" aria-pressed="true">Included</button>
      <button type="button" data-ctl="0" aria-pressed="false">Excluded</button>
    </span>
  </div>
  <span class="key"><i></i> Slide specification</span>
</div>

<div class="grids">
  <table class="grid" id="t-Sales"></table>
  <table class="grid" id="t-Rentals"></table>
</div>

<div class="notes">
  <p>The sample includes properties within <span class="radius">250</span> m of a storm overflow, covering 2021–2024 for sales and 2021–2023 for rentals.
  The dependent variable is log sale price or log weekly asking rent. Exposure is the average weekly spill count (12/24 rule) across all overflows within that radius from January 2021 to the transaction date.</p>
  <p>Sales controls include property type, new build status and tenure. Rental controls include property type, bedrooms and bathrooms.
  The linear trend measures years at quarterly intervals, starting at zero in 2021 Q1. N varies because each regression drops observations that its fixed effects fit perfectly.</p>
  <p>Standard errors appear in parentheses. The Conley cutoff stays at 1 km for all three radii. Other options are clustering by MSOA or LSOA and heteroskedasticity-robust errors (HC1). *** p&lt;0.01, ** p&lt;0.05, * p&lt;0.1.</p>
</div>

</main>

<script>
const DATA = {json.dumps(grids)};
const LOCS = ["None", "LAD", "MSOA", "LSOA"];
const TIMES = [
  ["None", "None"], ["Linear trend", "Linear trend"],
  ["Linear trend + calendar quarter", "Linear trend +<br>calendar quarter"],
  ["Year", "Year"], ["Year-quarter", "Year-quarter"], ["Year-month", "Year-month"],
  ["Year + calendar quarter", "Year +<br>calendar quarter"], ["Year + calendar month", "Year +<br>calendar month"],
  ["LAD x year", "District × year"], ["LAD x year-quarter", "District × year-quarter"], ["LAD x year-month", "District × year-month"],
  ["LAD x year + calendar quarter", "District × year +<br>calendar quarter"],
  ["LAD x year + LAD x calendar quarter", "District × year +<br>District × calendar quarter"],
  ["LAD x year + LAD x calendar month", "District × year +<br>District × calendar month"],
  ["MSOA x year-quarter", "MSOA × year-quarter"]
];
const SEP = new Set(["Linear trend", "Year", "LAD x year", "MSOA x year-quarter"]);
// Columns within each market in the headline hedonic slide table.
const SLIDE_SPECS = [
  [false, "None", "None"],
  [true, "None", "None"],
  [true, "MSOA", "None"],
  [true, "LSOA", "None"],
  [true, "LSOA", "LAD x year"],
  [true, "LSOA", "LAD x year + calendar quarter"]
];
let radius = "250", se = "conley", ctl = true;
const st = p => p < 0.01 ? "***" : p < 0.05 ? "**" : p < 0.1 ? "*" : "";
const f4 = x => (x < 0 ? "−" : "") + Math.abs(x).toFixed(4);
const find = (panel, loc, time) => DATA[radius].find(r => r.panel === panel && r.controls === ctl && r.location === loc && r.time === time);

const count = x => Math.round(x).toLocaleString("en-GB");
function diagnostics(r) {{
  return [
    "Observations: " + count(r.n),
    "Properties: " + count(r.properties),
    "Effective properties: " + count(r.properties_eff),
    "Properties accounting for 80% of the variation: " + count(r.properties_80),
    "From areas with both zero and positive spill exposure: " + (100 * r.share_mixed).toFixed(1) + "%"
  ].join("\\n");
}}

function render() {{
  document.querySelectorAll("[data-for-radius]").forEach(el => {{
    el.hidden = el.dataset.forRadius !== radius;
  }});
  document.querySelectorAll(".radius").forEach(el => {{ el.textContent = radius; }});
  for (const panel of ["Sales", "Rentals"]) {{
    const base = find(panel, "None", "None");
    let h = `<caption>${{panel}}</caption><thead><tr><th class="corner">Time controls</th>` +
      LOCS.map(l => `<th>${{l === "None" ? "No location FE" : l === "LAD" ? "District FE" : l + " FE"}}</th>`).join("") + `</tr></thead><tbody>`;
    for (const [t, label] of TIMES) {{
      h += `<tr${{SEP.has(t) ? ' class="sep"' : ""}}><th scope="row">${{label}}</th>`;
      for (const l of LOCS) {{
        // District x time already absorbs district FE, so the no-location-FE run is shown under District FE.
        const lad = t.startsWith("LAD x");
        const r = lad && l === "None" ? null : find(panel, lad && l === "LAD" ? "None" : l, t);
        if (!r) {{ h += `<td class="na">—</td>`; continue; }}
        const index = SLIDE_SPECS.findIndex(([controls, loc, time]) => controls === ctl && loc === l && time === t);
        const head = index >= 0 ? " head" : "";
        h += `<td class="k${{head}}" data-k="${{l}}|${{t}}" title="${{diagnostics(r)}}">` +
          (head ? `<span class="n">(${{index + 1 + (panel === "Rentals" ? SLIDE_SPECS.length : 0)}})</span>` : "") +
          `<span class="c">${{f4(r.coef)}}${{st(r["p_" + se])}}</span>` +
          `<span class="s">(${{r["se_" + se].toFixed(4)}})</span>` +
          `<span class="v">[${{(100 * r.ss_resid / base.ss_resid).toFixed(2)}}%]</span></td>`;
      }}
      h += `</tr>`;
    }}
    document.getElementById("t-" + panel).innerHTML = h + `</tbody>`;
  }}
}}
render();

document.querySelectorAll(".toggle button").forEach(b => b.addEventListener("click", () => {{
  if (b.dataset.radius) radius = b.dataset.radius;
  else if (b.dataset.se) se = b.dataset.se;
  else ctl = b.dataset.ctl === "1";
  b.parentElement.querySelectorAll("button").forEach(x => {{
    x.classList.toggle("on", x === b);
    x.setAttribute("aria-pressed", String(x === b));
  }});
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
