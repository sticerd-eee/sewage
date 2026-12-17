"""Rebuild the offline report from the saved aggregate results. No R or raw data needed."""
import json
import math
from pathlib import Path

root = Path(__file__).resolve().parent
data = {}
for key in ('baseline', 'economic', 'quarters', 'influence', 'windows', 'spatial',
            'shape', 'knots', 'heterogeneity', 'tails', 'thresholds', 'grid'):
    rows = json.loads((root / 'results' / (key + '.json')).read_text())
    for r in rows:
        r.pop('_row', None)
        assert not {'house_id','rental_id','latitude','longitude','postcode','id','site_id'} & r.keys()
        if 'se' in r:
            assert r['n'] > 0 and math.isfinite(r['b']) and r['se'] > 0
    data[key] = rows
    if key in ['baseline','windows','spatial','tails','shape','heterogeneity']:
        designs = {(r['variant'],r['term']) for r in rows}
        for v,t in designs:
            for m in ['Sales','Rentals']:
                if m=='Rentals' and v in ['category_a','no_other']:
                    continue
                assert sorted(r['spec'] for r in rows if (r['variant'],r['term'],r['market'])==(v,t,m))==list(range(1,8)), (key,v,t,m)
assert len(data['grid']) == 208
for b in data['baseline']:
    def match(key,variant):
        return next(r for r in data[key] if r['market']==b['market'] and r['spec']==b['spec'] and r['variant']==variant)
    for check in [match('windows','prior'),match('spatial','geo_base'),match('spatial','flat_250_max')]:
        assert b['n']==check['n'] and abs(b['b']-check['b'])<1e-7 and abs(b['se']-check['se'])<1e-7
    assert match('tails','cap_pool_10')['n']==b['n']
    assert abs(b['between']+b['within']-b['no_time'])<1e-6
    assert abs(sum(a['contribution'] for a in data['influence'] if a['market']==b['market'] and a['spec']==b['spec'])-b['b'])<1e-6
page = (root/'report.html.in').read_text()
page = page.replace('/*STYLE*/',(root/'style.css').read_text())
page = page.replace('/*DATA*/',json.dumps(data,ensure_ascii=False,allow_nan=False,separators=(',',':')).replace('</','<\\/'))
page = page.replace('/*SCRIPT*/',(root/'report.js').read_text())
out = root.with_suffix('.html')
out.write_text(page)
print(out, out.stat().st_size)
