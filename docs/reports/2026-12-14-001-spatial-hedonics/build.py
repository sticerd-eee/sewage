"""Package aggregate tables in a single offline file."""
import csv, json
from pathlib import Path
root=Path(__file__).resolve().parent
def cast(v):
    if not v:return None
    try:return int(v)
    except ValueError:
        try:return float(v)
        except ValueError:return v
data={}
for name in 'grid parts importance bands stress flood coverage shore heterogeneity mechanism split direct_checks'.split():
    with (root/'results'/f'{name}.csv').open() as fh:
        data[name]=[{k:cast(v) for k,v in a.items()} for a in csv.DictReader(fh)]
assert len(data['grid'])>4000 and len(data['bands'])==112
doc=(root/'report.html.in').read_text()
doc=doc.replace('/*CSS*/',(root/'style.css').read_text()).replace('/*JS*/',(root/'report.js').read_text())
doc=doc.replace('/*DATA*/',json.dumps(data,ensure_ascii=False,allow_nan=False,separators=(',',':')))
assert '/*DATA*/' not in doc and 'undefined' not in doc
root.with_suffix('.html').write_text(doc)
print(len(doc), {k:len(v) for k,v in data.items()})
