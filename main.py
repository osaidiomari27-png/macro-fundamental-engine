from __future__ import annotations
import csv, io, json, os, sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
import requests
from fastapi import FastAPI, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

ROOT=Path(__file__).resolve().parents[1]
DB=Path(os.getenv('MACRO_DB_PATH', str(ROOT/'data'/'macrodesk.sqlite3'))); DB.parent.mkdir(parents=True,exist_ok=True)
VERSION='14.0.0'
FRED='https://fred.stlouisfed.org/graph/fredgraph.csv?id='
SERIES={
'DGS2':('US 2Y Treasury yield','%','daily','Treasury via FRED public CSV'), 'DGS5':('US 5Y Treasury yield','%','daily','Treasury via FRED public CSV'),
'DGS10':('US 10Y Treasury yield','%','daily','Treasury via FRED public CSV'), 'DGS30':('US 30Y Treasury yield','%','daily','Treasury via FRED public CSV'),
'DFII10':('US 10Y TIPS real yield','%','daily','Treasury via FRED public CSV'), 'T10YIE':('US 10Y breakeven inflation','%','daily','FRED derived series'),
'FEDFUNDS':('Effective federal funds rate','%','monthly','Federal Reserve via FRED'), 'CPIAUCSL':('US CPI index','index','monthly','BLS via FRED'),
'CPILFESL':('US CPI less food and energy','index','monthly','BLS via FRED'), 'PCEPI':('PCE price index','index','monthly','BEA via FRED'),
'UNRATE':('US unemployment rate','%','monthly','BLS via FRED'), 'PAYEMS':('US nonfarm payrolls','thousands','monthly','BLS via FRED'),
'INDPRO':('US industrial production','index','monthly','Federal Reserve via FRED'), 'UMCSENT':('Michigan consumer sentiment','index','monthly','University of Michigan via FRED'),
'DCOILWTICO':('WTI spot price','USD/barrel','daily','EIA via FRED'), 'DEXUSEU':('USD per EUR','USD/EUR','daily','Federal Reserve H.10 via FRED'),
'DTWEXBGS':('Broad trade-weighted USD','index','daily','Federal Reserve via FRED'), 'VIXCLS':('CBOE VIX close','index','daily','CBOE via FRED'),
'BAMLH0A0HYM2':('US high-yield option-adjusted spread','percentage points','daily','ICE via FRED'), 'BAMLC0A0CM':('US investment-grade option-adjusted spread','percentage points','daily','ICE via FRED'),
'GDP':('US GDP','USD billions','quarterly','BEA via FRED'), 'M2SL':('US M2 money stock','USD billions','monthly','Federal Reserve via FRED'), 'HOUST':('US housing starts','thousands','monthly','Census via FRED'), 'RSAFS':('US retail sales','USD millions','monthly','Census via FRED'), 'JTSJOL':('US job openings','thousands','monthly','BLS via FRED'), 'JTSQUR':('US quits rate','%','monthly','BLS via FRED'), 'T5YIE':('US 5Y breakeven inflation','%','daily','FRED derived series')}
app=FastAPI(title='Macro Desk Engine',version=VERSION,description='Free-source macro research and journal backend. Not an execution or real-time exchange feed.')
app.add_middleware(CORSMiddleware,allow_origins=os.getenv('CORS_ORIGINS','*').split(','),allow_credentials=False,allow_methods=['GET','POST','PUT','DELETE'],allow_headers=['Content-Type','Authorization'])
API_TOKEN=os.getenv('MACRO_API_TOKEN','').strip()
@app.middleware('http')
async def token_guard(request, call_next):
    if API_TOKEN and request.url.path.startswith('/api/') and request.url.path not in ['/api/health','/api/metadata/source-limitations']:
        if request.headers.get('authorization','') != 'Bearer '+API_TOKEN:
            from starlette.responses import JSONResponse
            return JSONResponse({'detail':'Authorization required'},status_code=401)
    return await call_next(request)

def db():
 c=sqlite3.connect(DB,timeout=30); c.row_factory=sqlite3.Row; c.execute('PRAGMA journal_mode=WAL'); return c
def utc(): return datetime.now(timezone.utc).isoformat()
def init():
 with db() as c:
  c.executescript('''CREATE TABLE IF NOT EXISTS observations(id INTEGER PRIMARY KEY, series_id TEXT, observation_date TEXT, value REAL, units TEXT, source TEXT, source_url TEXT, fetched_at TEXT, status TEXT, UNIQUE(series_id,observation_date,source)); CREATE INDEX IF NOT EXISTS ix_obs ON observations(series_id,observation_date); CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY,source TEXT,started TEXT,finished TEXT,status TEXT,records INTEGER,message TEXT); CREATE TABLE IF NOT EXISTS journal(id INTEGER PRIMARY KEY,created TEXT,updated TEXT,instrument TEXT,side TEXT,thesis TEXT,catalysts TEXT,invalidation TEXT,risk_plan TEXT,status TEXT,result TEXT,notes TEXT); CREATE TABLE IF NOT EXISTS watchlist(id INTEGER PRIMARY KEY,created TEXT,symbol TEXT,asset_class TEXT,reason TEXT, UNIQUE(symbol,asset_class)); CREATE TABLE IF NOT EXISTS scenarios(id INTEGER PRIMARY KEY,created TEXT,title TEXT,instrument TEXT,base_case TEXT,alt_case TEXT,risk_case TEXT,catalysts TEXT,invalidation TEXT); CREATE TABLE IF NOT EXISTS cot_imports(id INTEGER PRIMARY KEY,report_date TEXT,market TEXT,category TEXT,long_contracts REAL,short_contracts REAL,open_interest REAL,source TEXT,imported_at TEXT, UNIQUE(report_date,market,category)); CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,event_date TEXT,country TEXT,event TEXT,importance TEXT,actual TEXT,forecast TEXT,previous TEXT,source TEXT, UNIQUE(event_date,country,event)); CREATE TABLE IF NOT EXISTS prices(id INTEGER PRIMARY KEY,symbol TEXT,price_date TEXT,close REAL,source TEXT,fetched_at TEXT, UNIQUE(symbol,price_date));''')
init()
class JournalIn(BaseModel): instrument:str; side:str='Neutral'; thesis:str=''; catalysts:str=''; invalidation:str=''; risk_plan:str=''; status:str='Idea'; result:str=''; notes:str=''
class WatchIn(BaseModel): symbol:str; asset_class:str='FX'; reason:str=''
class ScenarioIn(BaseModel): title:str; instrument:str='Macro'; base_case:str=''; alt_case:str=''; risk_case:str=''; catalysts:str=''; invalidation:str=''

def fetch(sid):
 url=FRED+sid; r=requests.get(url,timeout=20,headers={'User-Agent':'PersonalMacroResearch/1.0'}); r.raise_for_status(); rd=csv.DictReader(io.StringIO(r.content.decode('utf-8-sig','replace'))); out=[]
 for row in rd:
  d=(row.get('observation_date') or row.get('DATE') or '').strip(); v=(row.get(sid) or '').strip()
  if d and v not in ('','.','NA','N/A'):
   try: out.append((d,float(v)))
   except ValueError: pass
 if not out: raise ValueError('No valid observations returned')
 return out,url
    @app.get('/api/fred-test')
def fred_test():
    try:
        rows, url = fetch('DGS2')
        return {
            'status': 'success',
            'series': 'DGS2',
            'observations_found': len(rows),
            'latest_observation': {
                'date': rows[-1][0],
                'value': rows[-1][1]
            },
            'source': url
        }
    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f'FRED connection failed: {str(e)[:300]}'
        )
@app.get('/')
def root(): return {'service':'Macro Desk Engine','version':VERSION,'docs':'/docs'}
@app.get('/api/health')
def health():
 with db() as c: n=c.execute('select count(*) from observations').fetchone()[0]; last=c.execute('select max(fetched_at) from observations').fetchone()[0]
 return {'status':'ok','engine':'Macro Desk Engine','version':VERSION,'database':'SQLite WAL','observations':n,'last_fetch':last,'utc':utc(),'paid_api_keys_required':False,'execution_enabled':False}
@app.get('/api/catalog')
def catalog(): return {'series':[{'id':k,'name':v[0],'units':v[1],'frequency':v[2],'source':v[3]} for k,v in SERIES.items()]}
@app.get('/api/observations')
def observations(series:Optional[str]=None,limit:int=300):
 limit=max(1,min(limit,5000))
 with db() as c:
  rows=(c.execute('select * from observations where series_id=? order by observation_date desc limit ?', (series.upper(),limit)).fetchall() if series else c.execute('select o.* from observations o join (select series_id,max(observation_date) d from observations group by series_id) x on o.series_id=x.series_id and o.observation_date=x.d order by o.series_id limit ?', (limit,)).fetchall())
 return {'count':len(rows),'observations':[dict(r) for r in rows]}
@app.get('/api/series/{sid}')
def detail(sid:str,limit:int=500):
 sid=sid.upper()
 if sid not in SERIES: raise HTTPException(404,'Series not in catalog')
 with db() as c: rows=c.execute('select * from observations where series_id=? order by observation_date desc limit ?', (sid,max(1,min(limit,5000)))).fetchall()
 return {'metadata':{'id':sid,'name':SERIES[sid][0],'units':SERIES[sid][1],'frequency':SERIES[sid][2]},'observations':[dict(r) for r in rows]}
@app.post('/api/refresh')
def refresh():
 started=utc(); errors=[]; total=0; stamp=utc()
 for sid,meta in SERIES.items():
  try:
   rows,url=fetch(sid)
   with db() as c: c.executemany('insert into observations(series_id,observation_date,value,units,source,source_url,fetched_at,status) values(?,?,?,?,?,?,?,?) on conflict(series_id,observation_date,source) do update set value=excluded.value,source_url=excluded.source_url,fetched_at=excluded.fetched_at,status=excluded.status',[(sid,d,v,meta[1],'FRED public graph CSV',url,stamp,'retrieved') for d,v in rows])
   total+=len(rows)
  except Exception as e: errors.append({'series':sid,'error':str(e)[:220]})
 status='ok' if not errors else ('partial' if total else 'failed'); msg=f'{len(SERIES)-len(errors)} of {len(SERIES)} series refreshed; {len(errors)} failed.'
 with db() as c: c.execute('insert into runs(source,started,finished,status,records,message) values(?,?,?,?,?,?)',('FRED public CSV',started,utc(),status,total,msg))
 return {'status':status,'records_processed':total,'series_requested':len(SERIES),'series_succeeded':len(SERIES)-len(errors),'errors':errors,'message':msg,'note':'Native frequency/delay applies. FRED public CSV is not exchange real-time.'}
@app.get('/api/analysis/rates')
def rates():
 ids=['DGS2','DGS5','DGS10','DGS30','DFII10','T10YIE']
 with db() as c:
  latest={}
  for s in ids:
   rows=c.execute('select observation_date,value from observations where series_id=? order by observation_date desc limit 2',(s,)).fetchall(); latest[s]=[dict(x) for x in rows]
 def val(s,i=0): return latest.get(s,[])[i]['value'] if len(latest.get(s,[]))>i else None
 return {'latest':{s:latest[s][0] if latest[s] else None for s in ids},'spreads':{'2s10s':round(val('DGS10')-val('DGS2'),4) if val('DGS10') is not None and val('DGS2') is not None else None,'5s30s':round(val('DGS30')-val('DGS5'),4) if val('DGS30') is not None and val('DGS5') is not None else None},'changes':{s:round(val(s)-val(s,1),4) if val(s) is not None and val(s,1) is not None else None for s in ids},'interpretation_note':'Spread and day-change arithmetic only; drivers require separate evidence and are not inferred from yield movement alone.'}
@app.get('/api/analysis/macro')
def macro():
 ids=['CPIAUCSL','CPILFESL','PCEPI','UNRATE','PAYEMS','INDPRO','UMCSENT','FEDFUNDS','DCOILWTICO','DTWEXBGS','VIXCLS']
 with db() as c:
  res={}
  for s in ids:
   rows=c.execute('select observation_date,value from observations where series_id=? order by observation_date desc limit 13',(s,)).fetchall(); res[s]=[dict(x) for x in rows]
 return {'series':res,'method':'Raw latest observations and prior values. CPI/PCE growth calculations require period-aware interpretation; no regime score is asserted from this endpoint.'}
@app.get('/api/journal')
def journal():
 with db() as c: rows=c.execute('select * from journal order by id desc').fetchall()
 return {'items':[dict(r) for r in rows]}
@app.post('/api/journal')
def add_journal(x:JournalIn):
 t=utc()
 with db() as c: cur=c.execute('insert into journal(created,updated,instrument,side,thesis,catalysts,invalidation,risk_plan,status,result,notes) values(?,?,?,?,?,?,?,?,?,?,?)',(t,t,x.instrument,x.side,x.thesis,x.catalysts,x.invalidation,x.risk_plan,x.status,x.result,x.notes)); ident=cur.lastrowid
 return {'id':ident,'saved':True}
@app.put('/api/journal/{ident}')
def update_journal(ident:int,x:JournalIn):
 with db() as c: cur=c.execute('update journal set updated=?,instrument=?,side=?,thesis=?,catalysts=?,invalidation=?,risk_plan=?,status=?,result=?,notes=? where id=?',(utc(),x.instrument,x.side,x.thesis,x.catalysts,x.invalidation,x.risk_plan,x.status,x.result,x.notes,ident))
 if cur.rowcount==0: raise HTTPException(404,'Journal entry not found')
 return {'updated':True}
@app.delete('/api/journal/{ident}')
def delete_journal(ident:int):
 with db() as c: cur=c.execute('delete from journal where id=?',(ident,))
 if cur.rowcount==0: raise HTTPException(404,'Entry not found')
 return {'deleted':True}
@app.get('/api/watchlist')
def watchlist():
 with db() as c: rows=c.execute('select * from watchlist order by symbol').fetchall()
 return {'items':[dict(r) for r in rows]}
@app.post('/api/watchlist')
def add_watch(x:WatchIn):
 try:
  with db() as c: cur=c.execute('insert into watchlist(created,symbol,asset_class,reason) values(?,?,?,?)',(utc(),x.symbol.upper(),x.asset_class,x.reason)); ident=cur.lastrowid
 except sqlite3.IntegrityError: raise HTTPException(409,'Instrument already in watchlist')
 return {'id':ident,'saved':True}
@app.delete('/api/watchlist/{ident}')
def delete_watch(ident:int):
 with db() as c: cur=c.execute('delete from watchlist where id=?',(ident,))
 if cur.rowcount==0: raise HTTPException(404,'Not found')
 return {'deleted':True}
@app.get('/api/scenarios')
def scenarios():
 with db() as c: rows=c.execute('select * from scenarios order by id desc').fetchall()
 return {'items':[dict(r) for r in rows]}
@app.post('/api/scenarios')
def add_scenario(x:ScenarioIn):
 with db() as c: cur=c.execute('insert into scenarios(created,title,instrument,base_case,alt_case,risk_case,catalysts,invalidation) values(?,?,?,?,?,?,?,?)',(utc(),x.title,x.instrument,x.base_case,x.alt_case,x.risk_case,x.catalysts,x.invalidation)); ident=cur.lastrowid
 return {'id':ident,'saved':True}
@app.delete('/api/scenarios/{ident}')
def delete_scenario(ident:int):
 with db() as c: cur=c.execute('delete from scenarios where id=?',(ident,))
 if cur.rowcount==0: raise HTTPException(404,'Not found')
 return {'deleted':True}
@app.get('/api/runs')
def runs():
 with db() as c: rows=c.execute('select * from runs order by id desc limit 50').fetchall()
 return {'items':[dict(r) for r in rows]}
@app.get('/api/export')
def export():
 with db() as c: data={t:[dict(r) for r in c.execute(f'select * from {t}').fetchall()] for t in ['observations','runs','journal','watchlist','scenarios']}
 return data


# Additional desk research endpoints (offline-safe; no live feed claim).
@app.get('/api/analysis/desk')
def desk_snapshot():
    r=rates(); m=macro(); series=m['series']
    def last(s): return series.get(s,[])[0] if series.get(s) else None
    def older(s,n=1): return series.get(s,[])[n] if len(series.get(s,[]))>n else None
    def change(s,n=1):
        a=last(s); b=older(s,n)
        return round(a['value']-b['value'],4) if a and b else None
    def yoy(s):
        a=last(s); b=series.get(s,[])[12] if len(series.get(s,[]))>12 else None
        return round((a['value']/b['value']-1)*100,3) if a and b and b['value'] else None
    flags=[]
    if last('CPIAUCSL') and len(series.get('CPIAUCSL',[]))>12: flags.append('CPI YoY computed from stored monthly index observations; revisions/vintages are not point-in-time reconstructed.')
    else: flags.append('CPI YoY unavailable until at least 13 monthly observations are stored.')
    return {'generated_at':utc(),'rates':r,'macro':{'latest':{s:last(s) for s in ['CPIAUCSL','CPILFESL','PCEPI','UNRATE','PAYEMS','INDPRO','FEDFUNDS','DCOILWTICO','DTWEXBGS','VIXCLS']},'changes':{'unemployment_change_pp':change('UNRATE'),'payroll_change_thousands':change('PAYEMS'),'fed_funds_change_pp':change('FEDFUNDS'),'industrial_production_change':change('INDPRO')},'inflation_yoy_percent':{'CPI':yoy('CPIAUCSL'),'Core_CPI':yoy('CPILFESL'),'PCE':yoy('PCEPI')}},'interpretation':{'classification':'Not automatically assigned','limitations':flags+['This snapshot does not infer trade direction. Data frequency and source delays apply.']}}

@app.get('/api/cot')
def cot_records(limit:int=250):
    with db() as c: rows=c.execute('select * from cot_imports order by report_date desc,market limit ?', (max(1,min(limit,1000)),)).fetchall()
    return {'items':[dict(x) for x in rows],'note':'Imported COT rows only. No automated CFTC download is claimed in this version.'}

@app.post('/api/cot/import-csv')
def cot_import_csv(payload:dict):
    # Accept CSV text with report_date, market, category, long_contracts, short_contracts, open_interest columns.
    csv_text=payload.get('csv','')
    if not isinstance(csv_text,str) or not csv_text.strip(): raise HTTPException(400,'Provide CSV text in the csv field.')
    reader=csv.DictReader(io.StringIO(csv_text)); required={'report_date','market','category','long_contracts','short_contracts'}
    if not reader.fieldnames or not required.issubset(set(reader.fieldnames)): raise HTTPException(400,'Required columns: report_date, market, category, long_contracts, short_contracts; optional open_interest.')
    rows=[]; stamp=utc()
    for row in reader:
        try:
            d=row['report_date'].strip(); market=row['market'].strip(); cat=row['category'].strip()
            if not d or not market or not cat: continue
            long=float(row['long_contracts']); short=float(row['short_contracts']); oi=float(row.get('open_interest') or 0)
            rows.append((d,market,cat,long,short,oi,'User-imported CFTC CSV; source file should be verified',stamp))
        except Exception: continue
    if not rows: raise HTTPException(400,'No valid rows found.')
    with db() as c: c.executemany('insert into cot_imports(report_date,market,category,long_contracts,short_contracts,open_interest,source,imported_at) values(?,?,?,?,?,?,?,?) on conflict(report_date,market,category) do update set long_contracts=excluded.long_contracts,short_contracts=excluded.short_contracts,open_interest=excluded.open_interest,source=excluded.source,imported_at=excluded.imported_at',rows)
    return {'imported':len(rows),'status':'stored','source_note':'Imported CSV, not fetched or independently verified by this engine.'}

@app.get('/api/cot/analysis')
def cot_analysis(limit:int=500):
    with db() as c: rows=c.execute('select * from cot_imports order by report_date desc,market,category limit ?', (max(1,min(limit,1000)),)).fetchall()
    out=[]
    for x in rows:
        d=dict(x); d['net']=d['long_contracts']-d['short_contracts']; d['net_pct_oi']=round(d['net']/d['open_interest']*100,3) if d['open_interest'] else None; out.append(d)
    return {'items':out,'method':'Net = long minus short; net as percent of open interest where available. Not a signal.'}

@app.get('/api/export/csv')
def export_observations_csv():
    with db() as c: rows=c.execute('select series_id,observation_date,value,units,source,source_url,fetched_at,status from observations order by series_id,observation_date').fetchall()
    buf=io.StringIO(); w=csv.writer(buf); w.writerow(['series_id','observation_date','value','units','source','source_url','fetched_at','status']); w.writerows([tuple(x) for x in rows])
    from fastapi.responses import Response
    return Response(content=buf.getvalue(),media_type='text/csv',headers={'Content-Disposition':'attachment; filename=macro_observations.csv'})

@app.get('/api/metadata/source-limitations')
def source_limitations():
    return {'free_source_policy':'Core research backend uses public/free data. No paid keys are required.','live_status':'FRED refresh and official CFTC Legacy refresh are implemented but require live validation from deployment environment. Stooq optional daily feed is also unverified.','validated_live_in_this_session':False,'reason':'Outbound network access unavailable during build validation.','economic_calendar':'CSV import only; no reliable live calendar claimed.','market_data':'Optional Stooq daily history; no intraday or executable feed.','deployment':'Docker package included; hosting availability/pricing may change.','safe_remote_deployment':'Set MACRO_API_TOKEN and restricted CORS; HTTPS and host-level controls required.'}


# v14: free-source extensions. All ingest endpoints are subject to token middleware when configured.
CFTC_LEGACY='https://publicreporting.cftc.gov/resource/6dca-aqww.json'
@app.post('/api/cot/refresh-legacy')
def refresh_cot_legacy():
    """Fetch a bounded recent window from official CFTC Socrata Legacy futures-only dataset."""
    params={'$limit':'5000','$order':'report_date_as_yyyy_mm_dd DESC','$select':'report_date_as_yyyy_mm_dd,market_and_exchange_names,open_interest_all,noncomm_positions_long_all,noncomm_positions_short_all,comm_positions_long_all,comm_positions_short_all'}
    try:
        rr=requests.get(CFTC_LEGACY,params=params,timeout=35,headers={'User-Agent':'MacroDesk/14 public-data research'}); rr.raise_for_status(); payload=rr.json()
    except Exception as e: raise HTTPException(502,'CFTC fetch failed: '+str(e)[:180])
    stamp=utc(); rows=[]
    for x in payload:
        try:
            d=str(x['report_date_as_yyyy_mm_dd'])[:10]; m=x['market_and_exchange_names']; oi=float(x.get('open_interest_all') or 0)
            for cat,lkey,skey in [('Non-commercial','noncomm_positions_long_all','noncomm_positions_short_all'),('Commercial','comm_positions_long_all','comm_positions_short_all')]:
                rows.append((d,m,cat,float(x.get(lkey) or 0),float(x.get(skey) or 0),oi,'CFTC official Socrata Legacy futures-only',stamp))
        except Exception: continue
    with db() as c: c.executemany('insert into cot_imports(report_date,market,category,long_contracts,short_contracts,open_interest,source,imported_at) values(?,?,?,?,?,?,?,?) on conflict(report_date,market,category) do update set long_contracts=excluded.long_contracts,short_contracts=excluded.short_contracts,open_interest=excluded.open_interest,source=excluded.source,imported_at=excluded.imported_at',rows)
    return {'status':'ok','source':CFTC_LEGACY,'rows_processed':len(rows),'report_rows':len(payload),'note':'Legacy futures-only; this is not TFF or Disaggregated. Verify contract selection and avoid mixing report formats.'}

@app.get('/api/cot/markets')
def cot_markets(q:str='',limit:int=100):
    with db() as c: rows=c.execute('select market,max(report_date) as latest from cot_imports where market like ? group by market order by market limit ?',('%'+q+'%',max(1,min(limit,500)))).fetchall()
    return {'items':[dict(x) for x in rows]}

@app.post('/api/events/import-csv')
def import_events(payload:dict):
    csv_text=payload.get('csv',''); reader=csv.DictReader(io.StringIO(csv_text)); required={'event_date','country','event','importance'}
    if not reader.fieldnames or not required.issubset(set(reader.fieldnames)): raise HTTPException(400,'CSV columns required: event_date,country,event,importance; actual,forecast,previous optional.')
    rows=[]
    for x in reader:
        if not x.get('event_date') or not x.get('event') or not x.get('country'): continue
        rows.append((x['event_date'],x['country'],x['event'],x['importance'],x.get('actual',''),x.get('forecast',''),x.get('previous',''),'User CSV import'))
    with db() as c: c.executemany('insert into events(event_date,country,event,importance,actual,forecast,previous,source) values(?,?,?,?,?,?,?,?) on conflict(event_date,country,event) do update set importance=excluded.importance,actual=excluded.actual,forecast=excluded.forecast,previous=excluded.previous,source=excluded.source',rows)
    return {'imported':len(rows),'note':'Calendar data is user-imported; the terminal does not assert a verified free live economic calendar.'}
@app.get('/api/events')
def list_events(limit:int=500):
    with db() as c: rows=c.execute('select * from events order by event_date limit ?',(max(1,min(limit,1000)),)).fetchall()
    return {'items':[dict(x) for x in rows],'source_note':'User-imported event calendar; verify against official releases.'}

@app.post('/api/market/stooq-refresh')
def stooq_refresh(payload:dict):
    symbols=payload.get('symbols',[])
    if not isinstance(symbols,list) or not symbols: raise HTTPException(400,'symbols must be a non-empty list of Stooq ticker codes (e.g. eurusd, gc.f).')
    if len(symbols)>30: raise HTTPException(400,'Maximum 30 symbols per request.')
    total=0; errors=[]; stamp=utc()
    for sym in symbols:
        sym=str(sym).strip().lower()
        if not sym or len(sym)>30: continue
        try:
            u='https://stooq.com/q/d/l/?s='+sym+'&i=d'; r=requests.get(u,timeout=25,headers={'User-Agent':'Mozilla/5.0 MacroDesk/14'}); r.raise_for_status()
            rd=csv.DictReader(io.StringIO(r.text)); data=[]
            for row in rd:
                try: data.append((sym,row['Date'],float(row['Close']),'Stooq CSV (free; availability/terms may change)',stamp))
                except Exception: continue
            if not data: raise ValueError('No price rows returned')
            with db() as c: c.executemany('insert into prices(symbol,price_date,close,source,fetched_at) values(?,?,?,?,?) on conflict(symbol,price_date) do update set close=excluded.close,source=excluded.source,fetched_at=excluded.fetched_at',data)
            total+=len(data)
        except Exception as e: errors.append({'symbol':sym,'error':str(e)[:180]})
    return {'status':'partial' if errors else 'ok','records':total,'errors':errors,'warning':'Stooq symbols/data availability may be inconsistent. These daily close values are not intraday or execution quotes.'}
@app.get('/api/market/prices')
def price_data(symbol:str='',limit:int=1000):
    with db() as c: rows=c.execute('select * from prices where symbol like ? order by price_date desc limit ?',('%'+symbol.lower()+'%',max(1,min(limit,5000)))).fetchall()
    return {'items':[dict(x) for x in rows]}

@app.get('/api/analysis/transmission')
def transmission():
    """Data-driven macro map. Only observed metrics are populated; missing groups remain explicit."""
    with db() as c:
        latest={}
        for sid in SERIES:
            r=c.execute('select observation_date,value,units,source,status from observations where series_id=? order by observation_date desc limit 1',(sid,)).fetchone()
            if r: latest[sid]=dict(r)
        price_latest={}
        for sym in c.execute('select distinct symbol from prices').fetchall():
            r=c.execute('select price_date,close from prices where symbol=? order by price_date desc limit 1',(sym[0],)).fetchone()
            if r: price_latest[sym[0]]=dict(r)
    groups={
      'Rates & bond market':['DGS2','DGS5','DGS10','DGS30','DFII10','T10YIE','T5YIE','FEDFUNDS'],
      'Inflation':['CPIAUCSL','CPILFESL','PCEPI'],
      'Growth & demand':['GDP','INDPRO','RSAFS','HOUST','UMCSENT','M2SL'],
      'Labour':['UNRATE','PAYEMS','JTSJOL','JTSQUR'],
      'Credit & financial conditions':['VIXCLS','BAMLH0A0HYM2','BAMLC0A0CM'],
      'FX & commodities':['DTWEXBGS','DEXUSEU','DCOILWTICO']}
    # Label selected pairings as scenario context, not deterministic policy forecasts.
    present=lambda ids: all(latest.get(i) for i in ids)
    scenarios=[]
    if present(['DGS10','T10YIE','DFII10']):
      scenarios.append({'title':'Bond-market inflation / real-rate context','evidence':['10Y nominal yield','10Y breakeven inflation','10Y real yield'],'available':True,'reading':'Compare nominal yield changes with breakevens and real yields. A rise led by breakevens is consistent with inflation compensation increasing; a rise led by real yields may reflect real-rate expectations or term premium. Neither is a standalone policy signal.'})
    else: scenarios.append({'title':'Bond-market inflation / real-rate context','evidence':['10Y nominal yield','10Y breakeven inflation','10Y real yield'],'available':False,'reading':'Awaiting one or more of the linked yield observations.'})
    if present(['GDP','PAYEMS','UNRATE']):
      scenarios.append({'title':'Growth vs labour','evidence':['GDP','payrolls','unemployment rate'],'available':True,'reading':'Read growth and labour jointly. Strong GDP with softer labour indicators can indicate productivity, delayed labour response, or mixed-cycle conditions; confirm with revisions, participation, hours and demand data. Weak growth and weakening labour may increase easing pressure, subject to inflation.'})
    else: scenarios.append({'title':'Growth vs labour','evidence':['GDP','payrolls','unemployment rate'],'available':False,'reading':'Awaiting GDP, payroll and unemployment observations. Interpret partial indicators separately until coverage is complete.'})
    if present(['CPIAUCSL','UNRATE']):
      scenarios.append({'title':'Inflation vs labour slack','evidence':['CPI','unemployment rate'],'available':True,'reading':'Stable inflation alongside a weakening labour market is not equivalent to renewed inflation pressure. Policy trade-offs depend on core/service inflation, wage measures, expectations and persistence; avoid inferring a policy move from two indicators.'})
    else: scenarios.append({'title':'Inflation vs labour slack','evidence':['CPI','unemployment rate'],'available':False,'reading':'Awaiting CPI and labour observations for this combined context.'})
    group_data={}
    for name,ids in groups.items():
      available={sid:latest[sid] for sid in ids if sid in latest}
      missing=[sid for sid in ids if sid not in latest]
      group_data[name]={'available':available,'missing_series':missing,'coverage':f'{len(available)}/{len(ids)}'}
    return {'as_of':utc(),'groups':group_data,'prices':price_latest,'scenario_context':scenarios,'method':'Evidence-first: groups with stored observations are used; missing series are marked and do not block available analysis. Context notes describe conditional relationships, not causal certainty or trade signals.'}

@app.get('/api/analysis/intelligence')
def macro_intelligence():
    """Evidence-first macro reasoning: facts, regime hypotheses, policy, pricing and trade checks."""
    with db() as c:
        latest={}; prev={}; history={}
        for sid in SERIES:
            rows=c.execute('select observation_date,value,units,source,status from observations where series_id=? order by observation_date desc limit 14',(sid,)).fetchall()
            if rows:
                latest[sid]=dict(rows[0]); prev[sid]=dict(rows[1]) if len(rows)>1 else None; history[sid]=[dict(x) for x in rows]
    groups={
      'Growth & demand':['GDP','INDPRO','RSAFS','HOUST','UMCSENT','M2SL'],
      'Inflation':['CPIAUCSL','CPILFESL','PCEPI','T10YIE','T5YIE'],
      'Labour':['UNRATE','PAYEMS','JTSJOL','JTSQUR'],
      'Rates & policy':['DGS2','DGS5','DGS10','DGS30','DFII10','FEDFUNDS'],
      'Credit & financial conditions':['VIXCLS','BAMLH0A0HYM2','BAMLC0A0CM'],
      'FX & commodities':['DTWEXBGS','DEXUSEU','DCOILWTICO']}
    coverage={k:{'available':[x for x in ids if x in latest],'missing':[x for x in ids if x not in latest],'ratio':f'{sum(x in latest for x in ids)}/{len(ids)}'} for k,ids in groups.items()}
    def val(s): return latest.get(s,{}).get('value')
    def delta(s): return round(val(s)-prev[s]['value'],4) if val(s) is not None and prev.get(s) else None
    # Use only stored data; no unobserved/zero-filled proxy. CPI monthly YoY calculation when 13+ stored points exist.
    def yoy(s):
        a=history.get(s,[])
        return round((a[0]['value']/a[12]['value']-1)*100,3) if len(a)>=13 and a[12]['value'] else None
    metrics={'latest':latest,'changes':{s:delta(s) for s in ['DGS2','DGS10','DFII10','T10YIE','UNRATE','PAYEMS','FEDFUNDS','INDPRO','VIXCLS','DCOILWTICO']},'inflation_yoy':{s:yoy(s) for s in ['CPIAUCSL','CPILFESL','PCEPI']}}
    # Conditional readings, generated only when relevant observations exist.
    readings=[]; available=metrics['inflation_yoy']
    if val('GDP') is not None and (val('PAYEMS') is not None or val('UNRATE') is not None):
        readings.append({'stage':'Growth versus labour','reading':'GDP and labour evidence are jointly available in part. Strong output with weakening labour may reflect productivity, lagged hiring, sector mix or mixed-cycle dynamics. Check GDP revisions, hours, participation and demand before inferring the regime.','evidence':['GDP']+[s for s in ['PAYEMS','UNRATE','JTSJOL'] if val(s) is not None],'confidence':'Limited to coverage; GDP is quarterly and labour measures are not directly comparable frequencies.'})
    if (available.get('CPIAUCSL') is not None or available.get('PCEPI') is not None) and val('UNRATE') is not None:
        readings.append({'stage':'Inflation versus labour slack','reading':'Inflation and labour evidence are available. Stable or falling inflation alongside labour softening can improve the policy trade-off, but persistence, wage growth, expectations and composition matter.','evidence':[s for s in ['CPIAUCSL','PCEPI','UNRATE','PAYEMS'] if val(s) is not None],'confidence':'Do not infer a policy decision from a small indicator set.'})
    if all(val(s) is not None for s in ['DGS10','DFII10','T10YIE']):
        readings.append({'stage':'Nominal yield decomposition proxy','reading':'Compare nominal 10Y, real 10Y and breakeven movements. Breakevens are inflation compensation, not a pure inflation forecast; real yields can also reflect term-premium and liquidity effects.','evidence':['DGS10','DFII10','T10YIE'],'confidence':'Approximate decomposition only; nominal yield minus real yield and breakeven data may differ due to source construction.'})
    regime='Insufficient evidence to identify a broad regime.'
    if val('UNRATE') is not None and val('DGS10') is not None and (available.get('CPIAUCSL') is not None or available.get('PCEPI') is not None):
        regime='Mixed regime evidence: inflation, labour and rates are represented, but growth direction and persistence need corroboration. Avoid a forced regime label.'
    policy='Policy outlook not inferred: relevant inflation, labour, expectations and market-pricing coverage is incomplete or not directly comparable.'
    if any(available.get(x) is not None for x in ['CPIAUCSL','PCEPI']) and val('UNRATE') is not None and val('FEDFUNDS') is not None:
        policy='Policy reaction-function assessment can be attempted from inflation, labour and current policy-rate evidence; this is not a forecast of the next meeting. Compare persistence, wages/expectations and market pricing.'
    trade='No trade direction generated. Require a defined catalyst, pricing discrepancy, cross-asset confirmation, risk plan and invalidation; available macro facts alone are insufficient.'
    return {'generated_at':utc(),'coverage':coverage,'metrics':metrics,'conditional_readings':readings,'economic_regime':regime,'policy_outlook':policy,'market_pricing':'Market-pricing assessment requires observed prices/yields and dated changes. Stored daily closes are not intraday executable quotes.','trade_implications':trade,'missing_data_policy':'Missing series are listed by group and never treated as zero, neutral or directional evidence. Analysis proceeds using the observed subset and is explicitly qualified.','framework':['Facts: dated observations and provenance','Interpretation: conditional readings and competing explanations','Regime: synthesis with uncertainty','Policy: reaction-function implications, not a meeting prediction','Pricing: observed market response and what may already be discounted','Trade: catalyst, discrepancy, risk and invalidation; abstain when unsupported'],'method':'Evidence-first, cross-domain conditional reasoning. No arbitrary aggregate score, no fabricated data and no automatic trade signal.'}


# Cross-asset daily market data (Yahoo Finance chart endpoint; unofficial, delayed/non-guaranteed)
CROSSASSETS={
 'GC=F':('Gold','Precious metals'),'SI=F':('Silver','Precious metals'),'BZ=F':('Brent crude','Energy'),'CL=F':('WTI crude','Energy'),
 '^GSPC':('S&P 500','US large-cap'),'^NDX':('Nasdaq 100','US large-cap'),'^DJI':('Dow Jones','US large-cap'),' ^RUT':('Russell 2000','US small-cap'),
 '^N225':('Nikkei 225','International equities'),'^FTSE':('FTSE 100','International equities'),'^STOXX50E':('Euro Stoxx 50','International equities'),
 'SPY':('S&P 500 ETF','US large-cap'),'RSP':('S&P 500 equal-weight','Equity breadth'),'HYG':('High-yield credit ETF','Credit'),'LQD':('Investment-grade credit ETF','Credit'),
 '^VIX':('VIX','Volatility'),'HG=F':('Copper','Industrial commodities'),
 'XLK':('Technology sector ETF','US sectors'),'XLF':('Financials sector ETF','US sectors'),'XLI':('Industrials sector ETF','US sectors'),'XLE':('Energy sector ETF','US sectors'),
 'XLV':('Healthcare sector ETF','US sectors'),'XLY':('Consumer discretionary ETF','US sectors'),'XLP':('Consumer staples ETF','US sectors')}
CROSSASSETS['^RUT']=('Russell 2000','US small-cap')
def cross_asset_fetch(symbol):
 url='https://query1.finance.yahoo.com/v8/finance/chart/'+requests.utils.quote(symbol,safe='')+'?range=6mo&interval=1d'
 r=requests.get(url,timeout=18,headers={'User-Agent':'Mozilla/5.0'}); r.raise_for_status(); j=r.json(); result=j.get('chart',{}).get('result')
 if not result: raise ValueError('No chart data returned')
 q=result[0]['indicators']['quote'][0]; ts=result[0].get('timestamp',[]); closes=q.get('close',[])
 return [(datetime.fromtimestamp(t,timezone.utc).date().isoformat(),float(v)) for t,v in zip(ts,closes) if v is not None]
@app.get('/api/market/crossasset')
def crossasset_read():
 items=[]
 with db() as c:
  for sym,(name,group) in CROSSASSETS.items():
   rows=c.execute('select price_date,close from prices where symbol=? order by price_date desc limit 61',(sym,)).fetchall()
   latest=rows[0] if rows else None
   def pct(n): return round((latest['close']/rows[n]['close']-1)*100,2) if latest and len(rows)>n and rows[n]['close'] else None
   items.append({'symbol':sym,'name':name,'group':group,'latest':latest['close'] if latest else None,'date':latest['price_date'] if latest else None,'day_pct':pct(1),'20d_pct':pct(20),'60d_pct':pct(60),'status':'Stored daily data' if latest else 'No data'})
 return {'items':items,'source':'Yahoo Finance chart endpoint (unofficial)','note':'Daily market data; timestamps are observation dates, not guaranteed realtime.'}
@app.post('/api/market/crossasset-refresh')
def crossasset_refresh():
 errors=[]; total=0; stamp=utc()
 for sym,(name,group) in CROSSASSETS.items():
  try:
   rows=cross_asset_fetch(sym)
   with db() as c: c.executemany('insert into prices(symbol,price_date,close,source,fetched_at) values(?,?,?,?,?) on conflict(symbol,price_date) do update set close=excluded.close,source=excluded.source,fetched_at=excluded.fetched_at',[(sym,d,v,'Yahoo Finance chart (unofficial)',stamp) for d,v in rows])
   total+=len(rows)
  except Exception as e: errors.append({'symbol':sym,'error':str(e)[:180]})
 return {'ok':bool(total),'records':total,'errors':errors,'message':f'{len(CROSSASSETS)-len(errors)} of {len(CROSSASSETS)} symbols fetched; {len(errors)} failed.','source':'Yahoo Finance chart endpoint (unofficial)'}

@app.get('/api/market/crossasset-health')
def crossasset_health():
    with db() as c:
        stored=sum(c.execute('select count(*) from prices where symbol=?',(sym,)).fetchone()[0] for sym in CROSSASSETS)
    return {'endpoint_installed':True,'symbols':len(CROSSASSETS),'stored_observations':stored,'provider':'Yahoo Finance chart endpoint (unofficial)','health':'ready; refresh endpoint available'}
