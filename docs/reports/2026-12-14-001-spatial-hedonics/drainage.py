"""Pre-period hydrographic proxies on IHDTM's native grid. Read only the southern 750 km."""
import glob, rasterio, numpy as np, pyarrow.parquet as pq, pyarrow as pa
from pathlib import Path
root=Path(__file__).resolve().parent/'cache'
xy=pq.read_table(root/'coords.parquet')
x,y=[xy[k].to_numpy() for k in ('easting','northing')]
def read(tag,dtype):
    fn=glob.glob(f'data/raw/rivers/digimap*/ihdtm*/*{tag}*.asc')[0]
    with rasterio.open(fn) as src:
        assert src.shape==(26000,14000) and src.transform[2]==-25
        a=src.read(1,window=((11000,26000),(0,14000)),out_dtype=dtype)
        print(tag,a.min(),a.max(),flush=True)
        return a
r=14999-(y+25)//50
c=(x+25)//50
a=read('CCAR','int32')
count=a[r,c]
neigh=np.stack([a[r+i,c+j] for i in [-1,0,1] for j in [-1,0,1]])
del a
typ=read('SURF','int16')
land=typ[r,c]==2
t=np.stack([typ[r+i,c+j] for i in [-1,0,1] for j in [-1,0,1]])
# Surface flow concentration on mapped land cells only, removing river channels.
drain=np.where((t==2)&(neigh>0),neigh,0)
peak=drain.max(0)
local=np.where(land,np.maximum(count,0),0)
h=read('HGHT','int16')
dest=read('OUTF','int16')
# Follow the supplied D8 flow directions from each point to mapped water.
i,j=r.copy(),c.copy()
ok=typ[i,j]==2
for step in range(1500):
    idx=np.flatnonzero(ok)
    if not len(idx):break
    z=dest[i[idx],j[idx]].astype(int)
    z=np.where((z>=11)&(z<=19),z-10,z)
    valid=np.isin(z,[1,2,3,4,6,7,8,9])
    ok[idx[~valid]]=False
    idx=idx[valid]
    i[idx]+=1-(z[valid]-1)//3
    j[idx]+=(z[valid]-1)%3-1
    assert (i>=0).all() and (j>=0).all() and (i<15000).all() and (j<14000).all()
    ok[idx]=typ[i[idx],j[idx]]==2
good=np.isin(typ[i,j],[0,3,4])&(h[r,c]>-1000)&((h[i,j]>-1000)|(typ[i,j]==0))
rise=(h[r,c].astype(float)-np.where(typ[i,j]==0,0,h[i,j]))/10
print(step,good.sum(),np.unique(typ[i,j],return_counts=True),np.percentile(rise[good],[0,5,50,95,100]))
print(np.percentile(peak,[0,25,50,75,95,100]),np.percentile(local,[0,25,50,75,95,100]))
pq.write_table(pa.table(dict(easting=x,northing=y,hand=np.where(good,rise,np.nan),land=land,peak=peak,local=local,sea_out=typ[i,j]==0)),root/'drainage.parquet')
