"""H520 new-data-only local capture. No uploads, no trades, no prior-date requests.
Use locally for personal research only. Raw capture is NOT admission or warmup credit.
Requires pinned BaoStock 0.9.4; Python 3.9+ with Asia/Shanghai tzdata.
"""
import argparse, datetime as dt, hashlib, json, os, tempfile
from pathlib import Path
from zoneinfo import ZoneInfo

START=dt.date(2026,12,10)
END=dt.date(2027,6,30)

def encode(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),
                      allow_nan=False).encode('utf-8')

def local_dir(path):
    p=Path(path).expanduser().resolve()
    if any((q/'.git').exists() for q in (p,*p.parents)):
        raise ValueError('archive must be outside Git repository')
    p.mkdir(mode=0o700,parents=True,exist_ok=True)
    if os.name=='posix' and p.stat().st_mode&0o077:
        raise ValueError('directory must be private (chmod 700)')
    return p

def save_once(p, day, obj):
    data=encode(obj)
    target=p/(day+'.json')
    fd,name=tempfile.mkstemp(prefix='.capture-',dir=p)
    try:
        with os.fdopen(fd,'wb') as f:
            f.write(data);f.flush();os.fsync(f.fileno())
        # Exclusive atomic publish; existing captures are never overwritten.
        os.link(name,target)
        return hashlib.sha256(data).hexdigest()
    finally:
        os.unlink(name)

def read(rs):
    if str(rs.error_code)!='0':
        raise RuntimeError('provider error '+str(rs.error_code))
    fields=list(rs.fields); rows=[]
    while rs.next():
        values=rs.get_row_data()
        if len(values)!=len(fields):raise ValueError('row schema mismatch')
        rows.append(dict(zip(fields,values)))
    if str(rs.error_code)!='0':raise RuntimeError('provider read error')
    return {'fields':fields,'rows':rows}

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--archive',required=True)
    args=ap.parse_args()
    now=dt.datetime.now(ZoneInfo('Asia/Shanghai')); day=now.date()
    if not START<=day<=END or now.hour<20:
        raise SystemExit('No request: outside approved same-day collection gate')
    d=day.isoformat(); p=local_dir(args.archive)
    target=p/(d+'.json')
    if target.exists():
        print(json.dumps({'date':d,'status':'already_captured','sha256':hashlib.sha256(target.read_bytes()).hexdigest()}))
        return
    import baostock as bs
    from importlib.metadata import version
    if version('baostock')!='0.9.4':raise SystemExit('pinned client required: baostock==0.9.4')
    lg=bs.login()
    if str(lg.error_code)!='0':raise SystemExit('provider login failed')
    def ts():return dt.datetime.now(dt.timezone.utc).isoformat()
    captured={}
    status='capture_error'
    try:
        captured['calendar']=read(bs.query_trade_dates(start_date=d,end_date=d))
        cal=captured['calendar']['rows']
        if len(cal)!=1 or cal[0]['calendar_date']!=d:
            raise ValueError('calendar mismatch')
        if cal[0]['is_trading_day']=='0':
            print(json.dumps({'date':d,'status':'non_trading_day'}));return
        if cal[0]['is_trading_day']!='1':raise ValueError('unknown session')
        captured['roster']=read(bs.query_all_stock(day=d))
        captured['daily_bars']=read(bs.query_daily_history_k_AStock(date=d))
        captured['daily_factors']=read(bs.query_daily_adjust_factor(date=d))
        # Same-session benchmark observations only; no hidden warmup/backfill.
        fields='date,code,open,high,low,close,preclose,volume,amount'
        for code in ('sh.000852','sh.000905'):
            captured[code]=read(bs.query_history_k_data_plus(code,fields,start_date=d,end_date=d,frequency='d',adjustflag='3'))
        import re
        pat=re.compile(r'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}')
        roster={x['code'] for x in captured['roster']['rows'] if pat.fullmatch(x['code'])}
        bars=captured['daily_bars']['rows']
        if not bars or any(x['date']!=d or str(x['adjustflag'])!='3' for x in bars):
            raise ValueError('bar date/adjustment mismatch')
        ids=[x['code'] for x in bars if pat.fullmatch(x['code'])]
        if len(roster)<2500 or len(ids)!=len(set(ids)) or set(ids)!=roster:
            raise ValueError('incomplete mainboard roster or duplicate')
        factors=captured['daily_factors']['rows']
        if any(x['dividOperateDate']!=d for x in factors):
            raise ValueError('factor date mismatch')
        for code in ('sh.000852','sh.000905'):
            z=captured[code]['rows']
            if len(z)!=1 or z[0]['date']!=d or z[0]['code']!=code:
                raise ValueError('benchmark date mismatch')
        status='raw_captured_not_admitted'
        obj={'target_date':d,'source':'BaoStock 0.9.4','started_at':now.isoformat(),
             'observed_at':ts(),'status':status,'payloads':captured,
             'sample_role':'unclassified_pending_admission',
             'prospective_credit':False,'limitations':['same-provider roster only',
             'initial factor basis and stable identity not certified','no strategy signal evaluated']}
        h=save_once(p,d,obj)
        print(json.dumps({'date':d,'status':status,'rows':len(bars),'mainboard':len(roster),'sha256':h}))
    except Exception as e:
        # Keep failed partial captures separate so a same-day retry can succeed.
        stamp=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        obj={'target_date':d,'observed_at':ts(),'status':'hold','error_type':type(e).__name__,
             'payloads':captured,'prospective_credit':False}
        save_once(p,d+'.failed.'+stamp,obj)
        print(json.dumps({'date':d,'status':'hold','error_type':type(e).__name__}))
        raise SystemExit(2)
    finally:
        bs.logout()

if __name__=='__main__':main()
