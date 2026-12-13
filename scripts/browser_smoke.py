"""Headless browser interaction checks against synthetic, deterministic data."""
import json,threading
from pathlib import Path
from http.server import SimpleHTTPRequestHandler,ThreadingHTTPServer
from functools import partial
from playwright.sync_api import sync_playwright
from engine import analyze

ROOT=Path(__file__).resolve().parents[1]
STEP=900000
NOW=1800000000000
def market():
    rows=[]
    for i in range(250):
        p=60000+i*10
        t=NOW-(250-i)*STEP
        rows.append(dict(t=t,end=t+STEP-1,o=p,h=p+50,l=p-50,c=p+10,v=10,q=p*10,b=p*6))
    f=analyze(rows,'15m',NOW)
    return dict(as_of='2027-01-15T08:00:00+00:00',selected=f,analysis=dict(assessment='insufficient_data',summary='Synthetic fixture',interval='15m',horizon='fast',technical_bias='bullish',blockers=['Test'],missing=['fixture'],evidence=[],conflicts=[],caveat='Fixture'),frames=[f],selection=[],risk=dict(score=40,level='incomplete',reasons=[]),scenarios=[],depth=None,missing=['fixture'],source_status={},news_context=None,calendar=None,derivatives=None,venues=None,oi_history=None)

def run():
    server=ThreadingHTTPServer(('127.0.0.1',0),partial(SimpleHTTPRequestHandler,directory=str(ROOT)))
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        with sync_playwright() as p:
            browser=p.chromium.launch(headless=True)
            page=browser.new_page(viewport={'width':1440,'height':1000})
            errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
            def strategies():
                m=dict(return_pct=0,max_drawdown_pct=0,trade_count=0,win_rate_pct=None,profit_factor=None,fees=0)
                return dict(results=[dict(strategy=k,metrics=m,equity=[dict(t=NOW-STEP,equity=10000),dict(t=NOW,equity=10000)],strategy_counts={'flat':2}) for k in ('trend','mean_reversion','breakout','adaptive')],walk_forward=dict(folds=[],metrics=None,fixed_benchmarks=[],abstained_folds=0),scope='Synthetic fixture')
            watched=[]
            def route(r):
                path=r.request.url.split('/api/',1)[1].split('?',1)[0]
                if path=='watchlist' and r.request.method=='POST':
                    x=r.request.post_data_json;watched[:]=[dict(chain=x['chain'],address=x['address'],observation_status='not_observed')] if x['action']=='add' else []
                    r.fulfill(status=200,content_type='application/json',body=json.dumps(x));return
                fixtures={'runtime':lambda:dict(uptime_seconds=120,mean_cpu_pct_one_core=5,rss_bytes=104857600,threads=4,routes=[dict(route='GET /api/live',count=3,server_errors=0,p95_ms=5)],scope='Fixture runtime'),'alerts':lambda:dict(telegram_enabled=False,counts={'local_only':1},btc_risk=dict(confirmed='high',candidate='high',consecutive=2,stale=False),items=[dict(kind='btc_risk_change',delivery='local_only',created=NOW/1000,message='Fixture BTC risk alert')],scope='Fixture alerts'),'depth-history':lambda:dict(status='observed',start=NOW//1000-10,end=NOW//1000,step_seconds=5,expected=3,samples=[dict(slot=NOW//1000-5,low=59880,high=60120,mid=60000,levels=[[59990,'bid',10000],[60000,'ask',20000]])]),'watchlist':lambda:dict(items=watched),'launch-research':lambda:dict(status='ok',candidates=[dict(symbol='FIXTURE',chain='ethereum',address='0x'+'a'*40,age_hours=2,liquidity=10000,volume1h=2000,activity={'score':40},boosts_active=0,security={'status':'not_checked','flags':[],'unknown':[]},url='https://example.com')]),'strategy-compare':strategies,'market':market,'micro-shadow-history':lambda:dict(sessions=[dict(started_ms=NOW,saved_ms=NOW+1000,final=True,archive_state='closed',groups=[])],skipped=0,truncated=False),'micro-shadow':lambda:dict(state='observing',uptime_seconds=100,study=dict(samples=dict(samples=20),groups=[dict(kind='sell_absorption',scenario='moderate',horizon_seconds=5,resolved=2,candidates=3,pending=1,missing={},means=dict(net_bps=-2))])),'micro-library':lambda:dict(files=[dict(file='capture-20261212-000000-abcdefabcdef.sqlite3',state='closed',bytes=4096,records=3,start_ms=NOW,end_ms=NOW+200,duration_ms=200)]),'micro-archive':lambda:dict(state='disabled'),'micro-replay':lambda:dict(state='closed',done=True,next_cursor=3,rows=[dict(seq=1,wall_ms=NOW,elapsed_ms=0,kind='session_begin'),dict(seq=2,wall_ms=NOW+100,elapsed_ms=100,kind='event',event='aggTrade',price=60000,qty=.1,side='buy',trade_ms=NOW+100),dict(seq=3,wall_ms=NOW+200,elapsed_ms=200,kind='session_end',reason='normal_stop')]),'microstructure':lambda:dict(status='observed',period='250',start_ms=NOW-30000,end_ms=NOW,last_price=60000,receive_age_ms=10,buy_quote=200,sell_quote=100,full_10s=True,footprint_truncated=False,refill=dict(status='evaluated',candidates=[dict(side='bid',price=60000,cycles=3,matched_quote=30000,observed_refill_qty=.6,last_cycle_age_ms=20)]),patterns=dict(absorption_status='evaluated',sweep_status='insufficient',candidates=[dict(kind='sell_absorption',dominant_share=.8,quote=100000,count=25,price_change_bps=0,directional_excursion_bps=1)]),bars=[dict(t=NOW-250,o=60000,h=60000,l=60000,c=60000)],footprint=[dict(low=60000,buy_quote=200,sell_quote=100)],trades=[dict(t=NOW-1,price=60000,qty=.01,side='buy')]),'research-status':lambda:dict(mode='research_shadow',auto_paper_enabled=False,observation=dict(status='collecting',unique_candidates=0,resolved=0,pending=0)),'live':lambda:dict(status='unavailable',book=None,flow=None,liquidations={'status':'unavailable'}),
                    'news':lambda:dict(as_of=NOW/1000,missing=[],short=[],breaking=[],long=[]),
                    'meme-status':lambda:dict(status='warming_up',candidates=[],failures=[],coverage='Fixture'),
                    'analysis-history':lambda:[],'evaluation':lambda:dict(groups=[]),
                    'paper':lambda:dict(cash=10000,qty=0,equity=10000,realized_pnl=0,unrealized_pnl=0,fills=[],scope='Fixture'),
                    'auto-paper':lambda:dict(enabled=False,last={'state':'disabled'})}
                r.fulfill(status=200,content_type='application/json',body=json.dumps(fixtures.get(path,lambda:{})(),allow_nan=False))
            page.route('**/api/**',route)
            page.goto('http://127.0.0.1:'+str(server.server_port))
            page.wait_for_function("document.querySelector('#marketVerdict').textContent.includes('veri eksik')")
            assert page.locator('#workspaceMode').inner_text()=='Salt gözlem · işlemler kapalı'
            assert not page.locator('#healthPanel').is_visible()
            assert page.locator('#overviewRisk').inner_text()=='Belirsiz'
            assert 'fixture' in page.locator('#overviewMissing').inner_text()
            assert not page.locator('#overviewEvidence').is_visible()
            page.locator('.overview-details > summary').click()
            assert page.locator('#overviewEvidence').is_visible()
            page.locator('.overview-details > summary').click()
            assert page.locator('#overviewDirection').inner_text()=='Yukarı yönlü'
            page.wait_for_function("document.querySelector('#chartReadout').textContent.includes('80/120')")
            page.locator('#zoomIn').click()
            page.wait_for_function("document.querySelector('#chartReadout').textContent.includes('60/120')")
            chart=page.locator('#chart');chart.focus();chart.press('ArrowLeft')
            assert page.evaluate('view.offset')==5
            page.locator('#showEma21').uncheck()
            page.locator('#chartReset').click()
            assert page.evaluate('view.offset')==0
            page.locator('[data-view="system"]').click()
            page.locator('#alertAbove').fill('65000');page.locator('#alertApply').click()
            assert 'Etkin' in page.locator('#alertStatus').inner_text()
            page.locator('#alertClear').click()
            assert 'Kapalı' in page.locator('#alertStatus').inner_text()
            assert page.locator('#healthGrid .health-item').count()>=8
            page.locator('[data-view="lab"]').click()
            page.locator('#strategyCompare').click()
            page.wait_for_function("document.querySelector('#strategyResults').textContent.includes('mean_reversion')")
            assert page.locator('#strategyResults table').count()==3
            page.locator('[data-view="memes"]').click()
            page.locator('#launchScan').click()
            page.wait_for_function("document.querySelector('#launchResult').textContent.includes('FIXTURE')")
            page.locator('#launchResult').get_by_role('button',name='Takibe ekle').click()
            page.wait_for_function("document.querySelector('#watchResult').textContent.includes('not_observed')")
            page.locator('#watchResult').get_by_role('button',name='Takipten çıkar').click()
            page.wait_for_function("document.querySelector('#watchResult').textContent.includes('Takip listesi boş')")
            page.locator('[data-view="liquidity"]').click()
            page.locator('#heatRefresh').click()
            page.wait_for_function("document.querySelector('#heatNote').textContent.includes('1/3')")
            page.wait_for_function("document.querySelector('#runtimeStats').textContent.includes('GET /api/live')")
            page.wait_for_function("document.querySelector('#alertsResult').textContent.includes('Fixture BTC risk alert')")
            assert 'high' in page.locator('#alertsResult').inner_text()
            page.locator('[data-view="micro"]').click()
            page.wait_for_function("document.querySelector('#microStatus').textContent.includes('Canlı gözlem')")
            assert page.locator('#microTape table tr').count()==2
            assert 'Satış emilimi adayı' in page.locator('#microPatterns').inner_text()
            assert 'Alış seviyesinde tekrarlanan yenilenme adayı' in page.locator('#microRefill').inner_text()
            assert page.locator('#microFootprint table tr').count()==2
            page.locator('[data-view="replay"]').click()
            page.wait_for_function("document.querySelector('#replayFile').options.length===2")
            page.locator('#replayFile').select_option('capture-20261212-000000-abcdefabcdef.sqlite3')
            page.locator('#replayOpen').click()
            page.wait_for_function("document.querySelector('#replayStatus').textContent.includes('hazır')")
            page.locator('#replayStep').click()
            page.locator('#replayStep').click()
            assert page.locator('#replayProgress').get_attribute('max')=='3'
            assert page.evaluate('document.querySelector("#replayProgress").value')==2
            page.locator('#replayPlay').click()
            page.wait_for_function("document.querySelector('#replayStatus').textContent.includes('Kayıt sonu')")
            assert page.evaluate('document.querySelector("#replayProgress").value')==3
            page.locator('[data-view="microResearch"]').click()
            page.wait_for_function("document.querySelector('#microShadowStatus').textContent.includes('Gözlem aktif')")
            assert '2 / 3' in page.locator('#microShadowResults').inner_text()
            page.locator('#shadowHistoryRefresh').click()
            page.wait_for_function("document.querySelector('#shadowHistory').textContent.includes('Son kontrol noktası')")
            a=dict(candidates=120,resolved=110,means=dict(net_bps=2),missing=dict(missing_gap=10))
            b=dict(candidates=130,resolved=120,means=dict(net_bps=-1),missing={})
            g=dict(kind='sell_absorption',scenario='moderate',horizon_seconds=5,candidate=a,control=b)
            c=dict(kind='sell_absorption',scenario='moderate',horizon_seconds=5,matched_blocks=25,mean_net_difference_bps=3,uncertainty=dict(interval_bps=[1,5]))
            fixture=dict(version='micro-batch-review-v1',sources=[{}],excluded=[],pooled=dict(status='descriptive_only',warnings=[],groups=[g],comparisons=[c]))
            page.locator('#researchFile').set_input_files(dict(name='fixture.json',mimeType='application/json',buffer=json.dumps(fixture).encode()))
            page.wait_for_function("document.querySelector('#researchResults').textContent.includes('Satış emilimi')")
            assert '110 / 120' in page.locator('#researchResults').inner_text()
            page.locator('#researchHorizon').select_option('15')
            assert 'Bu filtrede sonuç yok' in page.locator('#researchResults').inner_text()
            page.locator('#researchClear').click()
            assert 'Henüz rapor yüklenmedi' in page.locator('#researchFileStatus').inner_text()
            page.locator('[data-view="overview"]').click()
            page.set_viewport_size({'width':390,'height':844})
            assert page.locator('#chart').is_visible()
            assert page.locator('#marketVerdict').is_visible()
            assert not page.locator('#memePanel').is_visible()
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth+2')
            assert not errors,errors
            browser.close()
        print('Browser smoke: desktop/mobile layout, zoom, keyboard pan, toggles, reset, alerts and health panel OK')
    finally:
        server.shutdown();server.server_close()
if __name__=='__main__':run()
