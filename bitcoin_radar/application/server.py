from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit,parse_qs
import json
from bitcoin_radar.orchestration.sources import market,meme_scan,get,BINANCE,MARKET_CACHE
from bitcoin_radar.providers.live import LiveMarket
from bitcoin_radar.providers.news import NewsCollector
from bitcoin_radar.providers.economic import EconomicCalendar
from bitcoin_radar.providers.memes import MemeRadar
from bitcoin_radar.orchestration.research import run_research,compare_periods,compare_strategies,compare_stops
from bitcoin_radar.simulation.ledger import PaperLedger
from bitcoin_radar.storage.analysis_history import AnalysisHistory
from bitcoin_radar.providers.llm_explain import explain
from bitcoin_radar.providers.liquidations import LiquidationStream
from bitcoin_radar.simulation.auto_paper import AutoPaper
from bitcoin_radar.simulation.limits import Limits
from bitcoin_radar.providers.etf import ETFCollector
from bitcoin_radar.orchestration.news_reaction import ReactionResearch
from bitcoin_radar.providers.launch_research import LaunchResearch
from bitcoin_radar.providers.macro_surprise import report as macro_report
from bitcoin_radar.providers.macro_context import MacroContext
from bitcoin_radar.storage.watchlist import Watchlist
from bitcoin_radar.storage.depth_history import DepthHistory
from bitcoin_radar.orchestration.watch_scanner import WatchScanner
from bitcoin_radar.orchestration.watch_security import WatchSecurity
from bitcoin_radar.providers.chain_transfers import TransferResearch
from bitcoin_radar.infra.system_log import configure as configure_log,event as log_event
from bitcoin_radar.infra.alerts import AlertStore,AlertWorker,Telegram
from bitcoin_radar.orchestration.risk_monitor import RiskMonitor
from bitcoin_radar.infra.runtime_metrics import METRICS,measured
from bitcoin_radar.storage.opportunities import OpportunityLog
from bitcoin_radar.research.prospective_resolver import OutcomeResolver
from bitcoin_radar.research.prospective_v2 import AuditV2
from bitcoin_radar.storage.micro_archive import RotatingArchive
from bitcoin_radar.storage.micro_library import catalog, event_page
from bitcoin_radar.research.micro_shadow import MicroShadow
from bitcoin_radar.storage.micro_checkpoint import ShadowCheckpoint,history as shadow_history
from bitcoin_radar.research.mode import shadow_enabled, auto_enabled, local_status
import time
import os,threading
LIVE=LiveMarket(lambda:get(BINANCE+'depth',{'symbol':'BTCUSDT','limit':1000}))
LIQ=LiquidationStream()
ROOT=Path(globals().get('_ENTRY_ROOT',Path(__file__).resolve().parents[2]))
NEWS=None
MEMES=None
PAPER=None
HISTORY=None
AUTO=None
WATCH=None
DEPTH_HISTORY=None
ALERTS=None
RISK_MONITOR=None
OPPORTUNITIES=None
SHADOW_CHECKPOINT=None
EXPLAIN_LOCK=threading.Lock()
CAL=EconomicCalendar(get)
ETF=ETFCollector(get)
REACTION=ReactionResearch(get)
LAUNCH=LaunchResearch(get)
MACRO=MacroContext(get,ROOT)
TRANSFERS=TransferResearch(os.environ.get('BITCOIN_RADAR_ETH_RPC'))
class Handler(BaseHTTPRequestHandler):
    def send_response(self,code,message=None):
        self._metric_status=code
        super().send_response(code,message)
    @measured
    def do_GET(self):
        url=urlsplit(self.path)
        try:
            if url.path=='/':
                data=(ROOT/'index.html').read_bytes(); content='text/html; charset=utf-8'; code=200
            elif url.path in ('/api/micro-library','/api/micro-replay'):
                q=parse_qs(url.query)
                try:
                    result=catalog(ROOT/'micro_data') if url.path=='/api/micro-library' else event_page(ROOT/'micro_data',q.get('file',[''])[0],int(q.get('after',['0'])[0]))
                    code=200
                except (ValueError,FileNotFoundError):
                    result={'error':'invalid or unavailable closed capture'};code=400
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8'
            elif url.path=='/api/micro-shadow-history':
                result=shadow_history(ROOT/'micro_shadow_data');data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/micro-shadow':
                result=LIVE.shadow.report() if LIVE.shadow is not None else {'state':'disabled'}
                if SHADOW_CHECKPOINT is not None:result['checkpoint']=SHADOW_CHECKPOINT.report()
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/micro-archive':
                result=LIVE.archive_report()
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/research-status':
                result=local_status(ROOT/'opportunities.sqlite3',AUTO)
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/opportunities':
                result=OPPORTUNITIES.report() if OPPORTUNITIES else {'items':[],'counts':[]}
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/runtime':
                result=METRICS.report();result['cache']=MARKET_CACHE.stats()
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/alerts':
                result=ALERTS.report() if ALERTS else {'items':[],'telegram_enabled':False,'counts':{}}
                result['btc_risk']=RISK_MONITOR.report() if RISK_MONITOR else None
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/cache-stats':
                data=json.dumps(MARKET_CACHE.stats(),allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/depth-history':
                q=parse_qs(url.query);result=DEPTH_HISTORY.report(int(q.get('minutes',['30'])[0])) if DEPTH_HISTORY else {'status':'empty','samples':[]}
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/chain-transfers':
                q=parse_qs(url.query);result=TRANSFERS.report(q.get('chain',[''])[0],q.get('address',[''])[0])
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/watchlist':
                result=WATCH.report(MEMES) if WATCH else {'items':[],'scope':'not started'}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/launch-research':
                result=LAUNCH.report()
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/meme-history':
                q=parse_qs(url.query)
                result=MEMES.history(q.get('chain',[''])[0],q.get('address',[''])[0]) if MEMES else []
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/meme-status':
                result=MEMES.report() if MEMES else {'status':'not_started','candidates':[],'failures':[]}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/evaluation':
                result=HISTORY.statistics() if HISTORY else {'groups':[]}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/auto-paper':
                result=AUTO.report() if AUTO else {'enabled':False,'last':{'state':'not_started'}}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/analysis-history':
                result=HISTORY.recent() if HISTORY else []
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/analysis-detail':
                q=parse_qs(url.query);result=HISTORY.detail(int(q.get('id',['0'])[0])) if HISTORY else None
                code=200 if result else 404;data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8'
            elif url.path=='/api/paper':
                result=PAPER.report(LIVE.report()) if PAPER else {'error':'not started'}
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200 if PAPER else 503
            elif url.path=='/api/stop-compare':
                q=parse_qs(url.query)
                result=compare_stops(get,q.get('interval',['15m'])[0],int(q.get('days',['14'])[0]),float(q.get('risk_fraction',['0.005'])[0]))
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/strategy-compare':
                q=parse_qs(url.query)
                result=compare_strategies(get,q.get('interval',['15m'])[0],int(q.get('days',['30'])[0]),float(q.get('risk_fraction',['0.005'])[0]))
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/backtest-compare':
                q=parse_qs(url.query)
                result=compare_periods(get,int(q.get('days',['14'])[0]))
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/backtest':
                q=parse_qs(url.query)
                result=run_research(get,q.get('interval',['15m'])[0],int(q.get('days',['14'])[0]))
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/macro-context':
                result=MACRO.report()
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/macro-surprise':
                result=macro_report(ROOT/'macro_surprises.json',time.time())
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/etf':
                result=ETF.report()
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/news-reaction':
                result=REACTION.report(NEWS.report()['news']) if NEWS else {'status':'unavailable','rows':[]}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/news':
                result=NEWS.report() if NEWS else {'error':'not started'}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200 if NEWS else 503
            elif url.path=='/api/microstructure':
                q=parse_qs(url.query);period=q.get('period',['250'])[0]
                if period not in ('tick','100','250','500','1000'):
                    result={'error':'unsupported period'};code=400
                else:
                    result=LIVE.micro.report(period);result['refill']=LIVE.refill.report();code=200
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8'
            elif url.path=='/api/live':
                data=json.dumps(dict(LIVE.report(),liquidations=LIQ.report()),allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path in ('/api/market','/api/memes'):
                result=market(parse_qs(url.query).get('mode',['auto'])[0],LIVE,NEWS,CAL,MACRO) if url.path=='/api/market' else MEMES.scan() if MEMES else {'error':'radar not started'}
                if url.path=='/api/market' and 'analysis' in result and HISTORY:
                    try:result['analysis_id']=HISTORY.record(result)
                    except Exception:result['analysis_id']=None;result['history_error']='archive unavailable'
                code=503 if 'error' in result else 200; data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode(); content='application/json; charset=utf-8'
            else:code=404; data=b'Not found'; content='text/plain'
        except Exception as e:
            log_event('http','get_failed',type(e).__name__)
            code=503; content='application/json'; data=json.dumps({'error':type(e).__name__}).encode()
        self.send_response(code); self.send_header('Content-Type',content); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length',str(len(data))); self.end_headers(); self.wfile.write(data)
    @measured
    def do_POST(self):
        code=400;result={'error':'invalid request'}
        try:
            if self.path not in ('/api/paper','/api/explain','/api/watchlist') or self.headers.get('Origin') not in ('http://127.0.0.1:8766','http://localhost:8766') or self.headers.get('Content-Type','').split(';')[0]!='application/json':raise ValueError('local JSON request required')
            size=int(self.headers.get('Content-Length','0'))
            if not 1<=size<=4096:raise ValueError('invalid request size')
            req=json.loads(self.rfile.read(size))
            if self.path=='/api/watchlist':
                if WATCH is None:raise ValueError('watchlist not started')
                result=WATCH.change(req['action'],req['chain'],req['address']);code=200
            elif self.path=='/api/explain':
                report=HISTORY.detail(int(req['id'])) if HISTORY else None
                if not report:raise ValueError('archived analysis required')
                if not EXPLAIN_LOCK.acquire(blocking=False):raise ValueError('model busy')
                try:result=explain(report);code=200
                finally:EXPLAIN_LOCK.release()
            else:
                if shadow_enabled():raise ValueError('manual virtual fills disabled in research shadow mode')
                if PAPER is None:raise ValueError('paper ledger not started')
                result=PAPER.place(req['side'],req.get('amount',0),req['id'],LIVE.report());code=200
        except (ValueError,KeyError,TypeError,IndexError) as e:result={'error':str(e)}
        except Exception as e:
            log_event('http','post_failed',type(e).__name__);code=503;result={'error':'local operation unavailable'}
        data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode()
        self.send_response(code);self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
if __name__=='__main__':
    if not (ROOT/'index.html').is_file():
        raise SystemExit('Launch from a Bitcoin Radar checkout using python app.py')
    server=ThreadingHTTPServer(('127.0.0.1',8766),Handler)
    configure_log(ROOT/'logs');log_event('app','starting')
    NEWS=NewsCollector(get,ROOT/'news.sqlite3');NEWS.start()
    MEMES=MemeRadar(get,ROOT/'memes.sqlite3');MEMES.start()
    PAPER=PaperLedger(ROOT/'paper.sqlite3')
    HISTORY=AnalysisHistory(ROOT/'analysis.sqlite3')
    WATCH=Watchlist(ROOT/'watchlist.sqlite3')
    telegram=None
    if os.environ.get('BITCOIN_RADAR_TELEGRAM')=='1':
        try:telegram=Telegram(os.environ.get('BITCOIN_RADAR_TELEGRAM_TOKEN'),os.environ.get('BITCOIN_RADAR_TELEGRAM_CHAT'))
        except ValueError:log_event('telegram','invalid_configuration','ValueError')
    ALERTS=AlertStore(ROOT/'alerts.sqlite3',telegram=telegram)
    ALERT_WORKER=AlertWorker(ALERTS);ALERT_WORKER.start()
    WATCH_SCANNER=WatchScanner(WATCH,get,alerts=ALERTS);WATCH_SCANNER.start()
    WATCH_SECURITY=WatchSecurity(WATCH,get,alerts=ALERTS);WATCH_SECURITY.start()
    if os.environ.get('BITCOIN_RADAR_RECORD_MICRO')=='1':
        try:
            LIVE.archive=RotatingArchive(ROOT/'micro_data');LIVE.archive.start()
        except Exception as e:
            LIVE.archive_error=type(e).__name__
            log_event('micro_archive','start_failed',LIVE.archive_error)
    if os.environ.get('BITCOIN_RADAR_MICRO_SHADOW')=='1':
        if shadow_enabled() and os.environ.get('BITCOIN_RADAR_RECORD_MICRO')=='1':LIVE.shadow=MicroShadow()
        else:log_event('micro_shadow','disabled','requires research observation and capture')
    if LIVE.shadow is not None:
        SHADOW_CHECKPOINT=ShadowCheckpoint(ROOT/'micro_shadow_data',LIVE.shadow,LIVE.archive_report)
        SHADOW_CHECKPOINT.start()
    LIVE.start();LIQ.start()
    DEPTH_HISTORY=DepthHistory(ROOT/'depth-history.sqlite3',LIVE.report);DEPTH_HISTORY.start()
    OPPORTUNITIES=OpportunityLog(ROOT/'opportunities.sqlite3')
    resolver=OutcomeResolver(ROOT/'opportunities.sqlite3',lambda params:get(BINANCE+'klines',params))
    resolver.start()
    audit_v2=None
    if shadow_enabled():
        try:
            audit_v2=AuditV2(ROOT/'prospective-v2.sqlite3',lambda params:get(BINANCE+'klines',params),PAPER.top,limits=Limits(trailing=os.environ.get('BITCOIN_RADAR_TRAILING')=='1'))
            audit_v2.start()
        except Exception as e:log_event('prospective_v2','start_failed',type(e).__name__)
    def record_coverage(result):
        if audit_v2 is not None:
            try:audit_v2.record(result,LIVE.report())
            except Exception as e:log_event('prospective_v2','record_failed',type(e).__name__)
    def auto_market():
        try:result=market('auto',LIVE,NEWS,CAL,MACRO)
        except Exception as e:
            record_coverage({})
            try:RISK_MONITOR.observe({})
            except Exception as alert_error:log_event('btc_risk','observe_failed',type(alert_error).__name__)
            raise
        record_coverage(result)
        if AUTO is not None and not AUTO.enabled:AUTO.audit(result,dict(state='shadow_only',reason='auto paper disabled'))
        try:RISK_MONITOR.observe(result)
        except Exception as e:log_event('btc_risk','observe_failed',type(e).__name__)
        if 'analysis' in result:
            try:HISTORY.record(result)
            except Exception:pass
        return result
    RISK_MONITOR=RiskMonitor(ALERTS,auto_market)
    AUTO=AutoPaper(ROOT/'auto-paper.sqlite3',auto_market,LIVE.report,enabled=auto_enabled(),limits=Limits(trailing=os.environ.get('BITCOIN_RADAR_TRAILING')=='1'),opportunities=OPPORTUNITIES);AUTO.start()
    if not AUTO.enabled:RISK_MONITOR.start()
    try:
        print('Bitcoin Radar: http://127.0.0.1:8766'); server.serve_forever()
    except KeyboardInterrupt:pass
    finally:
        server.server_close()
        log_event('app','stopping')
        if audit_v2 is not None:audit_v2.stop()
        resolver.stop();RISK_MONITOR.stop();AUTO.stop();WATCH_SECURITY.stop();WATCH_SCANNER.stop();ALERT_WORKER.stop();DEPTH_HISTORY.stop();LIVE.stop();LIQ.stop();NEWS.stop();MEMES.stop()
        if LIVE.shadow is not None:LIVE.shadow.close()
        if LIVE.archive is not None:LIVE.close_archive()
        if SHADOW_CHECKPOINT is not None:SHADOW_CHECKPOINT.close()
