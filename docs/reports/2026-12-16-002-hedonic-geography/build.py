"""Build a standalone report from the aggregate R output. Python 3.9+."""
import json
from pathlib import Path
from itertools import product
from html import escape

folder = Path(__file__).resolve().parent
markets = ['Sales', 'Rentals']
radii = [250, 500, 1000]
places = {'district':'District', 'msoa':'MSOA', 'lsoa':'LSOA'}
clocks = {'DY':'District × year + calendar quarter', 'YQ':'Year-quarter'}
keys = list(product(markets,radii,clocks,places))

def read(prefix,*dims):
    rows = [row for path in folder.glob(prefix+'*.json') for row in json.loads(path.read_text())]
    data = {tuple(row[f] for f in ('market','radius','clock','place',*dims)): row for row in rows}
    assert len(data) == len(rows)
    assert set(x[:4] for x in data) == set(keys)
    return data

fits, paired, geo, hist, supp, common = [read(n) for n in ('fits','paired','balance','history','support','common_radii')]
past = read('prices','index')
nextyear = read('forward','start','forecast')
subset = read('restricted','gap')
assert len(nextyear)==108 and len(past)==len(subset)==72

def fmt(z):
    return '0.00' if abs(z)<.00005 else f'{100*z:.2f}'.replace('-','−')
def pct(z):
    return f'{z:.1%}'
def slope(x,coef='coef',se='se'):
    return fmt(x[coef])+' <small>('+fmt(x[se])+')</small>'
def num(n):
    return f'{n:,}'
def fixed(z):
    return f'{z:.2f}'
def stick(x):
    return f'<span class="bar" style="--pct:{100*x:.3f}%">{pct(x)}</span>'
def pair(x):
    return fmt(x['base'])+' → '+fmt(x['adjusted'])

def diagnostics(k):
    m,r,t,g = k
    f,p,b,h,s,c = (d[k] for d in [fits,paired,geo,hist,supp,common])
    a1,a2 = (past[k+(v,)] for v in ('a250','a500'))
    early,full,late = (nextyear[k+ij] for ij in [(2021,2023),(2021,2024),(2022,2024)])
    lo,hi = (subset[k+(v,)] for v in (.1,.25))
    assert p['n']==s['n']<=f['n'] and s['gap1']<=s['gap025']<=s['gap01']
    assert c['n']==common[m,250,'DY','district']['n']
    if g=='district':
        delta = ['–']*4
    else:
        prev = paired[m,r,t,'district' if g=='msoa' else 'msoa']
        diff = p['coef']-prev['coef']
        assert abs(prev['coef']-(p['removed_share']*p['removed_beta']+(1-p['removed_share'])*p['coef']))<1e-7
        delta = [fmt(diff),fmt(p['paired_se']),pct(p['removed_share']),fmt(p['removed_beta'])]
    return [
        [num(f['properties']),num(f['properties_80']),stick(f['small_ss']),stick(f['top1']),pct(f['top10'])],
        [stick(s['gap01']),stick(s['gap025']),stick(s['gap1']),pct(s['weight025']),pct(s['weight1'])],
        [fmt(f['coef'])]+[fmt(f[j]) for j in ('trimarea','trim10','trim1','trim10m')],
        [num(b['n']),pair(b),fmt(b['median_move']),fmt(b['max_move']),pct(b['partial_r2'])],
        [pair(a1),pair(a2),fmt(a2['pre_slope']),pct(a2['n']/a2['available'])],
        [pct(h['q1n']),stick(h['q1ss']),stick(h['ss21']),fmt(p['coef']),slope(h)],
        [fixed(x['slope']) for x in (early,full,late)]+[fixed(x['correlation']) for x in (full,late)],
        [num(p['n']),fmt(p['coef'])]+delta,
        [fmt(p['coef']),slope(lo),slope(hi),slope(s,'strict_coef','strict_se')],
        [fmt(paired[m,r,'YQ',g]['coef']),fmt(paired[m,r,'DY',g]['coef']),fmt(paired[m,r,'DY',g]['both']),fmt(paired[m,r,'DY',g]['time_se'])],
        [fmt(p['coef']),num(c['n']),slope(c),stick(p['set_share']),fmt(p['set_beta'])],
    ]

tabs = [
('Do a few homes carry the estimate?', 'Properties|For 80%|Small areas|Top 1%|Top 10',
 'Pool transactions for each property. Its weight is the share of squared residual historical spill frequency it contributes after all controls. “For 80%” counts how many highest-weight properties together supply 80% of this variation. Small areas have fewer than ten observed properties. The last three columns show shares of variation.'),
('How often is there a direct comparison?', '0.1 spill|0.25 spills|1 spill|Weight ≥0.25|Weight ≥1',
 'The first three columns give the share of transactions with another property of the same type in the same area and year-quarter differing by at least the stated number of spills per week, in either direction. The last two give their shares of identifying variation. Both time specifications use the same observations here. These are stricter comparisons than the regressions require.'),
('What happens when we exclude influential observations?', 'Original|Small areas out|10 homes out|Top 1% out|10 MSOAs out',
 'Each column after the first is a separate refit. Drop areas with fewer than ten properties, the ten homes with the largest absolute summed residual-exposure × price-residual scores, the highest-weight 1% of homes, or the ten highest-weight MSOAs. Rankings are model-specific. Removing high-weight homes can change the population being compared.'),
('How sensitive are the estimates to local amenities?', 'N|Base → all|Median move|Largest move|Partial R²',
 'On the same matched English sample, add 31 non-empty combinations of five groups of controls covering river proximity, river size, coast, flood risk and terrain, and other local amenities. Movements are absolute changes in 100β. Partial R² is the share of residual spill variation explained by all five groups together. Some of these attributes may also affect how much spills matter.'),
('Does the local price level before 2021 matter?', '250 m index|500 m index|Prior gradient|Coverage',
 'Each pair shows the coefficient before and after adding a local sale price index from 2015–19, using the same records within each pair. Index distances are independent of the spill radius. Prior gradient gives 100 times the slope of the 500 m log price index on historical spill frequency with the same controls. Coverage uses the 500 m index. Earlier prices may already reflect pollution.'),
('How much does early 2021 matter?', 'Q1 records|Q1 weight|2021 weight|Full|From 2022',
 'The first two columns refer to 2021 Q1. The last excludes all 2021 transactions, with historical spill frequency still measured from January 2021. The comparison therefore also changes the mix of years and properties.'),
('Does historical spill frequency predict subsequent spills?', '2023|2024|2024 later|Corr. 2024|Corr. later',
 'Regress the subsequent calendar year’s total weekly rate at the same overflows on historical spill frequency with the original controls. The first two use all transactions in earlier years. “Later” uses only 2022–23 transactions to predict 2024. The last two columns show partial correlations. Slopes are in spills per week, with no multiplier. This tests persistence, not household beliefs.'),
('How much changes on identical transactions?', 'N|100β|Change|Paired SE|SS lost|Removed slope',
 'Each change is relative to the next coarser geography on identical records. The paired SE clusters the difference in regression scores by district. SS lost is the share of the coarser model’s residual exposure sum of squares absorbed by finer FEs. The removed slope is the coefficient on that removed component. Differences can reflect heterogeneous effects, measurement error or confounding.'),
('What if we insist on closer comparisons?', 'Full|Gap ≥0.1|Gap ≥0.25|Area × quarter × type',
 'The middle columns restrict all models to records with a different home of the same type in the same LSOA and year-quarter at least 0.1 or 0.25 spills per week away. The last column instead interacts each row’s area with year-quarter and property type on the full common sample. This replaces both time specifications. These selected comparisons can be imprecise.'),
('Does combining the time controls change the result?', 'Year-quarter|District × year + CQ|Combined|Paired SE',
 'All estimates use identical records. Combined includes district × year and year-quarter FEs. CQ denotes recurring calendar-quarter effects. The SE compares the first two columns, clustering their difference by district. This table is the same with either time selection.'),
('What changes across radii or within a fixed set of overflows?', 'Full|Shared N|Shared estimate|Same-set SS|Same-set slope',
 'Shared uses only the transactions eligible at all three radii. This changes the population substantially. The last two columns return to the common sample within each radius and add a separate FE for each area and exact combination of nearby overflows. They report the share of variation left and the resulting coefficient. The remaining variation is driven by transaction timing.'),
]

def table(headers,rows):
    head = ''.join('<th scope="col">'+escape(c)+'</th>' for c in headers.split('|'))
    body = ''
    for i,(label,values) in enumerate(rows):
        assert len(values) == len(headers.split('|'))-1
        body += '<tr><th scope="row">'+label+'</th>'+''.join('<td>'+v+'</td>' for v in values)+'</tr>'
    return '<div class="scroll"><table><thead><tr>'+head+'</tr></thead><tbody>'+body+'</tbody></table></div>'

def label(m,r):
    return ('Sales' if m=='Sales' else 'Rents')+' · '+('1 km' if r==1000 else str(r)+' m')

base = table('Market · radius|Time|District|MSOA|LSOA',[
    (label(m,r),[t]+[slope(fits[m,r,t,g],se='se_conley') for g in places])
    for m,r,t in product(markets,radii,clocks)])
values = {k: diagnostics(k) for k in keys}
panels = ''
for i,(title,headers,desc) in enumerate(tabs):
    panels += f'<details {"open" if i==0 else ""}><summary><span>{i+1:02}</span>{title}</summary><p>{desc}</p>'
    for t in clocks:
        rows = [(label(m,r)+' · '+places[g],values[m,r,t,g][i]) for m,r,g in product(markets,radii,places)]
        panels += f'<section class="{t}">'+table('Market · radius · FE|'+headers,rows)+'</section>'
    panels += '</details>'
template = (folder/'report.html.in').read_text()
folder.with_suffix('.html').write_text(template.replace('%%TABLE%%',base).replace('%%PANELS%%',panels))
print('Validated 36 specifications and 11 diagnostic panels.')
