from pathlib import Path
import osmium as o, shapely as sh, numpy as np, pyproj, collections, pickle
root=Path(__file__).resolve().parent
src=Path('data/raw/travel_time_computation/r5r/united-kingdom-261111.osm.pbf')
tags={'highway':['motorway','trunk','primary','motorway_link','trunk_link','primary_link'],
      'railway':['rail'],'landuse':['industrial','recreation_ground','village_green','forest'],
      'leisure':['park','recreation_ground','nature_reserve'],'natural':['wood'],
      'man_made':['wastewater_plant'],'water':['river'],'waterway':['river','riverbank']}
f=o.FileProcessor(str(src)).with_locations().with_filter(o.filter.EntityFilter(o.osm.WAY)).with_filter(o.filter.TagFilter(*[(k,t) for k,v in tags.items() for t in v]))
fac=o.geom.WKBFactory()
out=collections.defaultdict(list)
invalid=0
for w in f:
    t=w.tags
    if t.get('highway') in tags['highway']: key='road'
    elif t.get('railway')=='rail' and not t.get('service'):key='rail'
    elif t.get('man_made')=='wastewater_plant':key='works'
    elif t.get('landuse')=='industrial':key='industrial'
    elif t.get('waterway')=='river':key='big_river'
    elif t.get('water')=='river' or t.get('waterway')=='riverbank':key='water'
    elif t.get('leisure') in tags['leisure'] or t.get('landuse') in ('recreation_ground','village_green'):
        if t.get('access') in ('no','private'):continue
        key='park'
    elif t.get('natural')=='wood' or t.get('landuse')=='forest':key='wood'
    else:continue
    try:out[key].append(fac.create_linestring(w))
    except RuntimeError:invalid+=1
print('invalid',invalid,flush=True)
transform=pyproj.Transformer.from_crs(4326,27700,always_xy=True).transform
for key,v in out.items():
    geom=sh.transform(sh.from_wkb(v),transform,interleaved=False)
    if key not in ('road','rail','big_river'):
        closed=sh.is_ring(geom)&(sh.get_num_coordinates(geom)>=4)
        geom[closed]=[sh.Polygon(g) for g in geom[closed]]
    print(key,len(v),sh.total_bounds(geom),flush=True)
    with open(root/'cache'/f'{key}.pkl','wb') as file: pickle.dump(geom,file,protocol=5)
