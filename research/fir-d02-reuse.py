import json,glob,subprocess,numpy as np,pathlib,sys
root=sys.argv[1]
paths=sorted(glob.glob(str(pathlib.Path(root)/'*/STATUS.json')))
assert len(paths)==16, 'Expected all 16 original artifact directories'
records=[]; stats=[]
for p in paths:
 d=pathlib.Path(p).parent
 subprocess.run(['sha256sum','-c','SHA256SUMS.txt'],cwd=d,check=True,stdout=subprocess.DEVNULL)
 s=json.load(open(p)); stats.append(s)
 records+=json.load(open(d/'moments.json'))
assert all(r['columns']==['intercept','own_vwap_return_bp','own_flow','peer_vwap_return_bp','random_vwap_return_bp','random_flow','peer_flow'] for r in records)
records.sort(key=lambda x:x['date']); assert len(set(r['date'] for r in records))==len(records)
def unpack(r):
 return np.array(r['xtx']),np.array(r['xty']),r['yty']
def fit(rows,ix):
 A=sum((unpack(r)[0] for r in rows)); b=sum((unpack(r)[1] for r in rows)); return np.linalg.solve(A[np.ix_(ix,ix)],b[ix])
def mse(r,ix,c):
 A,b,y=unpack(r); return (y-2*c@b[ix]+c@A[np.ix_(ix,ix)]@c)/r['n']
def contemporaneous(r):
 A,_,_=unpack(r); n=r['n']; cov=A[1,2]-A[0,1]*A[0,2]/n; return cov/np.sqrt((A[1,1]-A[0,1]**2/n)*(A[2,2]-A[0,2]**2/n))
train=[r for r in records if r['date']<'20250101']; test=[r for r in records if r['date']>='20250101']
# Frozen comparison: intercept + prior own VWAP return vs same + own signed trade-flow.
a=[0,1];b=[0,1,2];ca=fit(train,a);cb=fit(train,b)
rows=[{'date':r['date'],'n':r['n'],'contemporaneous_corr':float(contemporaneous(r)),'base_mse':float(mse(r,a,ca)),'flow_mse':float(mse(r,b,cb)),'delta':float(mse(r,a,ca)-mse(r,b,cb))} for r in test]
out={'artifacts_verified':len(stats),'read_stock_days':sum(s['network']['read_stock_days'] for s in stats),'core_pass_stock_days':sum(s['network']['core_pass_stock_days'] for s in stats),'vwap_pass_dates':sum(s['vwap_clock_gate_pass'] for s in stats),'moment_dates':len(records),'train_dates':len(train),'test_dates':len(test),'train_windows':sum(r['n'] for r in train),'test_windows':sum(r['n'] for r in test),'train_flow_coef':float(cb[2]),'contemporaneous_positive_dates':int(sum(contemporaneous(r)>0 for r in records)),'contemporaneous_median_corr':float(np.median([contemporaneous(r) for r in records])),'test_mean_mse_base':float(np.mean([r['base_mse'] for r in rows])),'test_mean_mse_flow':float(np.mean([r['flow_mse'] for r in rows])),'test_positive_dates':sum(r['delta']>0 for r in rows),'test_median_delta':float(np.median([r['delta'] for r in rows])),'test_daily':rows}
print(json.dumps(out,indent=2));json.dump(out,open(sys.argv[2],'w'),indent=2)
