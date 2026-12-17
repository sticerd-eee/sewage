from pathlib import Path
from zipfile import ZipFile
from io import BytesIO
import numpy as np, pyarrow.parquet as pq, pyarrow as pa
root=Path(__file__).resolve().parent/'cache'
xy=pq.read_table(root/'coords.parquet')
x,y=[xy[k].to_numpy() for k in ('easting','northing')]
dem=np.full((14200,14200),np.nan,dtype='float32')
z=ZipFile(root/'terrain.zip')
for tile in z.namelist():
    if not tile.endswith('.zip'):continue
    sub=ZipFile(BytesIO(z.read(tile)))
    data=sub.read(next(i for i in sub.namelist() if i.endswith('.asc'))).split(b'\n',5)
    nc,nr,e,n,size=[int(i.split()[1]) for i in data[:5]]
    if n>660000:continue
    assert nc==nr==200 and size==50
    v=np.fromstring(data[-1],sep=' ',dtype='float32').reshape(200,200)[::-1]
    dem[n//50:n//50+200,e//50:e//50+200]=v
i=y//50;j=x//50
height=dem[i,j]
slope=np.hypot(dem[i+1,j]-dem[i-1,j],dem[i,j+1]-dem[i,j-1])
neighbours=np.array([dem[i+a,j+b] for a,b in [(0,5),(0,-5),(-5,0),(5,0),(3,4),(-3,4),(3,-4),(-3,-4)]])
relief=height-np.nanmean(neighbours,axis=0)
for k in (height,slope,relief):print(np.isnan(k).sum(),np.nanpercentile(k,[0,50,95,100]))
pq.write_table(pa.table(dict(easting=x,northing=y,height=height,slope_pct=slope,relief=relief)),root/'terrain.parquet')
