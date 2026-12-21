"""Build the hedonic fixed-effects page from the three saved radius grids."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RADII = (250, 500, 1000)
grids = {"prior": {}, "12m": {}}
for radius in RADII:
    filename = "fe_grid.json" if radius == 250 else f"fe_grid_{radius}m.json"
    grids["prior"][radius] = json.loads((HERE / "results" / filename).read_text())
    grids["12m"][radius] = json.loads((HERE / "results" / f"fe_grid_12m_{radius}m.json").read_text())


def radius_math(tex):
    """Typeset each radius once, then switch visibility along with the tables."""
    return "".join(
        f'<span data-for-radius="{r}"{"" if r == 1000 else " hidden"}>'
        f'{tex.replace("RADIUS", str(r))}</span>'
        for r in RADII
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
tbody tr.group {{ border-bottom: 0; }}
tbody tr.group th {{ padding-bottom: 2px; font-size: 12px; font-weight: 500; color: var(--muted); }}
tbody th.sub {{ padding-left: 14px; }}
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
  <li>{term} measures average weekly spill events within <span class="radius">1000</span> m <span data-for-window="prior">from January 2021 to the transaction date</span><span data-for-window="12m" hidden>over the 365 days before the transaction date</span>.</li>
  <li>\\(\\boldsymbol{{X}}_i\\): property characteristics</li>
  <li>\\(\\lambda_{{\\ell(i)}}\\): location fixed effects, where \\(\\ell(i)\\) is the district, MSOA, or LSOA of property \\(i\\)</li>
  <li>\\(f(t)\\): common time controls (linear trend, time fixed effects, or a combination of both)</li>
  <li>\\(g_{{d(i)}}(t)\\): location-by-time fixed effects, where \\(d(i)\\) is the district or MSOA of property \\(i\\)</li>
</ul>
</div>

<h3 id="tables">Regression Tables</h3>

<div class="intro">
  <p>The selected radius determines which properties enter the sample and which overflows count toward each property's exposure.
  The exposure window switch measures exposure over the 365 days before the transaction. Its sample starts in 2022, so every window spans a full year.</p>
  <ul>
    <li>Each cell reports the estimate of \\(\\beta\\) from a separate regression. Columns vary the location fixed effects \\(\\lambda_{{\\ell(i)}}\\).
    Rows vary the controls. The first row has no property or time controls. The second adds property characteristics \\(\\boldsymbol{{X}}_i\\) only.
    Every row below keeps property controls and adds common time controls \\(f(t)\\) or location-by-time fixed effects \\(g_{{d(i)}}(t)\\).</li>
    <li>Each cell reports three statistics:
      <ol>
        <li>The estimated coefficient \\(\\hat{{\\beta}}\\).</li>
        <li>Its standard error (in parentheses), with the estimation method selectable using the buttons.</li>
        <li>The share of identifying variation in {term} retained [in square brackets], relative to the regression without location fixed effects or time controls that has the same property controls, exposure window, radius and market (100%). For the first row this is its own first cell. For every other row it is the first cell of the property controls only row. Identifying variation is measured by the residual sum of squares of weekly spill exposure after partialling out all other regressors and the fixed effects.</li>
      </ol>
    </li>
    <li>Blue outlines mark the six specifications for the presentation slides, numbered in slide order for sales (1 to 6) and rentals (7 to 12). They are marked at every radius and in both exposure windows.</li>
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
      <button type="button" data-radius="250" aria-pressed="false">250 m</button>
      <button type="button" data-radius="500" aria-pressed="false">500 m</button>
      <button type="button" data-radius="1000" class="on" aria-pressed="true">1000 m</button>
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
  <div class="control">Exposure window
    <span class="toggle" role="group" aria-label="Exposure window">
      <button type="button" data-win="prior" class="on" aria-pressed="true">Since January 2021</button>
      <button type="button" data-win="12m" aria-pressed="false">Previous 12 months, 2022 onward</button>
    </span>
  </div>
  <span class="key"><i></i> Slide specification</span>
</div>

<div class="grids">
  <table class="grid" id="t-Sales"></table>
  <table class="grid" id="t-Rentals"></table>
</div>

<div class="notes">
  <p>The sample includes properties within <span class="radius">1000</span> m of a storm overflow, covering <span data-for-window="prior">2021–2024 for sales and 2021–2023 for rentals</span><span data-for-window="12m" hidden>2022–2024 for sales and 2022–2023 for rentals</span>.
  The dependent variable is log sale price or log weekly asking rent. Exposure is the average weekly spill count (12/24 rule) across all overflows within that radius <span data-for-window="prior">from January 2021 to the transaction date</span><span data-for-window="12m" hidden>over the 365 days before the transaction date</span>.</p>
  <p>Sales controls include property type, new build status and tenure. Rental controls include property type, bedrooms and bathrooms.
  The linear trend measures years at quarterly intervals, starting at zero in 2021 Q1. N varies because each regression drops observations that its fixed effects fit perfectly.</p>
  <p>Standard errors appear in parentheses. The Conley cutoff stays at 1 km for all three radii. Other options are clustering by MSOA or LSOA and heteroskedasticity-robust errors (HC1). *** p&lt;0.01, ** p&lt;0.05, * p&lt;0.1.</p>
</div>

</main>

<script>
const DATA = {json.dumps(grids)};
const LOCS = ["None", "LAD", "MSOA", "LSOA"];
// The first two rows have no time controls. Every later row keeps property controls.
const BASE_ROWS = [[false, "No property or time controls"], [true, "Property controls only"]];
const TIMES = [
  ["Linear trend", "Linear trend"],
  ["Linear trend + calendar quarter", "Linear trend +<br>calendar quarter"],
  ["Year", "Year"], ["Year-quarter", "Year-quarter"], ["Year-month", "Year-month"],
  ["Year + calendar quarter", "Year +<br>calendar quarter"], ["Year + calendar month", "Year +<br>calendar month"],
  ["LAD x year", "District × year"], ["LAD x year-quarter", "District × year-quarter"], ["LAD x year-month", "District × year-month"],
  ["LAD x year + calendar quarter", "District × year +<br>calendar quarter"],
  ["LAD x year + LAD x calendar quarter", "District × year +<br>District × calendar quarter"],
  ["LAD x year + LAD x calendar month", "District × year +<br>District × calendar month"],
  ["MSOA x year-quarter", "MSOA × year-quarter"]
];
const SEP = new Set(["Year", "LAD x year", "MSOA x year-quarter"]);
// Columns within each market in the presentation slide table.
const SLIDE_SPECS = [
  [false, "None", "None"],
  [true, "None", "None"],
  [true, "MSOA", "None"],
  [true, "MSOA", "Year"],
  [true, "MSOA", "LAD x year"],
  [true, "MSOA", "LAD x year-quarter"]
];
let radius = "1000", se = "conley", win = "prior";
const st = p => p < 0.01 ? "***" : p < 0.05 ? "**" : p < 0.1 ? "*" : "";
const f4 = x => (x < 0 ? "−" : "") + Math.abs(x).toFixed(4);
const find = (panel, ctl, loc, time) => DATA[win][radius].find(r => r.panel === panel && r.controls === ctl && r.location === loc && r.time === time);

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
  document.querySelectorAll("[data-for-window]").forEach(el => {{
    el.hidden = el.dataset.forWindow !== win;
  }});
  document.querySelectorAll(".radius").forEach(el => {{ el.textContent = radius; }});
  for (const panel of ["Sales", "Rentals"]) {{
    const row = (ctl, t, label, cls) => {{
      const base = find(panel, ctl, "None", "None");
      let h = `<tr${{cls ? ` class="${{cls}}"` : ""}}><th scope="row"${{ctl && t !== "None" ? ' class="sub"' : ""}}>${{label}}</th>`;
      for (const l of LOCS) {{
        const r = find(panel, ctl, l, t);
        if (!r) {{ h += `<td class="na">—</td>`; continue; }}
        const index = SLIDE_SPECS.findIndex(([controls, loc, time]) => controls === ctl && loc === l && time === t);
        const head = index >= 0 ? " head" : "";
        h += `<td class="k${{head}}" data-k="${{ctl}}|${{l}}|${{t}}" title="${{diagnostics(r)}}">` +
          (head ? `<span class="n">(${{index + 1 + (panel === "Rentals" ? SLIDE_SPECS.length : 0)}})</span>` : "") +
          `<span class="c">${{f4(r.coef)}}${{st(r["p_" + se])}}</span>` +
          `<span class="s">(${{r["se_" + se].toFixed(4)}})</span>` +
          `<span class="v">[${{(100 * r.ss_resid / base.ss_resid).toFixed(2)}}%]</span></td>`;
      }}
      return h + `</tr>`;
    }};
    let h = `<caption>${{panel}}</caption><thead><tr><th class="corner">Controls</th>` +
      LOCS.map(l => `<th>${{l === "None" ? "No location FE" : l === "LAD" ? "District FE" : l + " FE"}}</th>`).join("") + `</tr></thead><tbody>`;
    for (const [ctl, label] of BASE_ROWS) h += row(ctl, "None", label, "");
    h += `<tr class="sep group"><th scope="rowgroup" colspan="${{LOCS.length + 1}}">Property controls plus</th></tr>`;
    for (const [t, label] of TIMES) h += row(true, t, label, SEP.has(t) ? "sep" : "");
    document.getElementById("t-" + panel).innerHTML = h + `</tbody>`;
  }}
}}
render();

document.querySelectorAll(".toggle button").forEach(b => b.addEventListener("click", () => {{
  if (b.dataset.radius) radius = b.dataset.radius;
  else if (b.dataset.se) se = b.dataset.se;
  else win = b.dataset.win;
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
