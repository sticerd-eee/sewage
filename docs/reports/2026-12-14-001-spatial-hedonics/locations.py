from pathlib import Path
import numpy as np, shapely as sh, pyarrow.parquet as pq, pyarrow as pa, pickle, sqlite3, rasterio, sys, glob
from scipy.spatial import cKDTree
root=Path(__file__).resolve().parent/'cache'
xy=pq.read_table(root/'coords.parquet')
x,y=[xy[k].to_numpy() for k in ('easting','northing')]
points=sh.points(x,y)
out={}
if sys.argv[1]=='land':
    for k in ['park','road','rail','industrial','works','big_river','wood','water']:
        with open(root/(k+'.pkl'),'rb') as f: geoms=pickle.load(f)
        tree=sh.STRtree(geoms)
        idx=tree.nearest(points)
        out[k]=sh.distance(points,geoms[idx])
        print(k,np.percentile(out[k],[0,25,50,95,100]),flush=True)
elif sys.argv[1]=='history':
    tree=sh.STRtree(points)
    db=sqlite3.connect(root/'Recorded_Flood_Outlines.gpkg')
    out={s:np.zeros(len(x),dtype=np.int32) for s in ['fluvial','sea','drain','other']}
    for src,raw in db.execute("select flood_src,shape from Recorded_Flood_Outlines where end_date < '2021-01-01' and shape is not null"):
        offset=8+[0,32,48,48,64][(raw[3]>>1)&7]
        poly=sh.from_wkb(raw[offset:])
        key='fluvial' if src in ['main river','ordinary watercourse','ephemeral watercourse'] else 'sea' if src=='sea' else 'drain' if src in ['drainage','sewer'] else 'other'
        out[key][tree.query(poly,predicate='intersects')]+=1
    print({k:int((v>0).sum()) for k,v in out.items()})
elif sys.argv[1]=='size':
    with rasterio.open(glob.glob('data/raw/rivers/digimap*/ihdtm*/*CCAR*.asc')[0]) as src:
        cells=src.read(1)
        for t in (10,100,1000):
            rows,cols=np.nonzero(cells>=t*400)
            xx,yy=rasterio.transform.xy(src.transform,rows,cols)
            out['basin'+str(t)]=cKDTree(np.column_stack([xx,yy])).query(np.column_stack([x,y]))[0]
            print(t,len(xx),np.percentile(out['basin'+str(t)],[0,50,90,100]),flush=True)
else: raise ValueError()
pq.write_table(pa.table(dict(easting=x,northing=y,**out)),root/(sys.argv[1]+'.parquet'))
