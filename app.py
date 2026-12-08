from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit,parse_qs
import json
from sources import market,meme_scan,get,BINANCE
from live import LiveMarket
from news import NewsCollector
from economic import EconomicCalendar
from memes import MemeRadar
from research import run_research,compare_periods
from paper import PaperLedger
LIVE=LiveMarket(lambda:get(BINANCE+'depth',{'symbol':'BTCUSDT','limit':1000}))
ROOT=Path(__file__).parent
NEWS=None
MEMES=None
PAPER=None
CAL=EconomicCalendar(get)
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url=urlsplit(self.path)
        try:
            if url.path=='/':
                data=(ROOT/'index.html').read_bytes(); content='text/html; charset=utf-8'; code=200
            elif url.path=='/api/meme-history':
                q=parse_qs(url.query)
                result=MEMES.history(q.get('chain',[''])[0],q.get('address',[''])[0]) if MEMES else []
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/meme-status':
                result=MEMES.report() if MEMES else {'status':'not_started','candidates':[],'failures':[]}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/paper':
                result=PAPER.report(LIVE.report()) if PAPER else {'error':'not started'}
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200 if PAPER else 503
            elif url.path=='/api/backtest-compare':
                q=parse_qs(url.query)
                result=compare_periods(get,int(q.get('days',['14'])[0]))
                data=json.dumps(result,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/backtest':
                q=parse_qs(url.query)
                result=run_research(get,q.get('interval',['15m'])[0],int(q.get('days',['14'])[0]))
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path=='/api/news':
                result=NEWS.report() if NEWS else {'error':'not started'}
                data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode();content='application/json; charset=utf-8';code=200 if NEWS else 503
            elif url.path=='/api/live':
                data=json.dumps(LIVE.report(),allow_nan=False).encode();content='application/json; charset=utf-8';code=200
            elif url.path in ('/api/market','/api/memes'):
                result=market(parse_qs(url.query).get('mode',['auto'])[0],LIVE,NEWS,CAL) if url.path=='/api/market' else MEMES.scan() if MEMES else {'error':'radar not started'}
                code=503 if 'error' in result else 200; data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode(); content='application/json; charset=utf-8'
            else:code=404; data=b'Not found'; content='text/plain'
        except Exception as e:
            code=503; content='application/json'; data=json.dumps({'error':type(e).__name__}).encode()
        self.send_response(code); self.send_header('Content-Type',content); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length',str(len(data))); self.end_headers(); self.wfile.write(data)
    def do_POST(self):
        code=400;result={'error':'invalid request'}
        try:
            if self.path!='/api/paper' or self.headers.get('Origin') not in ('http://127.0.0.1:8766','http://localhost:8766') or self.headers.get('Content-Type','').split(';')[0]!='application/json':raise ValueError('local JSON request required')
            size=int(self.headers.get('Content-Length','0'))
            if not 1<=size<=4096 or PAPER is None:raise ValueError('invalid request size or state')
            req=json.loads(self.rfile.read(size))
            result=PAPER.place(req['side'],req.get('amount',0),req['id'],LIVE.report());code=200
        except (ValueError,KeyError,TypeError,IndexError) as e:result={'error':str(e)}
        except Exception:code=503;result={'error':'paper ledger unavailable'}
        data=json.dumps(result,ensure_ascii=False,allow_nan=False).encode()
        self.send_response(code);self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
if __name__=='__main__':
    NEWS=NewsCollector(get,ROOT/'news.sqlite3');NEWS.start()
    MEMES=MemeRadar(get,ROOT/'memes.sqlite3');MEMES.start()
    PAPER=PaperLedger(ROOT/'paper.sqlite3')
    LIVE.start()
    try:
        print('Bitcoin Radar: http://127.0.0.1:8766'); ThreadingHTTPServer(('127.0.0.1',8766),Handler).serve_forever()
    finally:
        LIVE.stop();NEWS.stop();MEMES.stop()
