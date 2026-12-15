"""Optional read-only Ethereum ERC-20 event research. No wallet or private key."""
import json,re,time,os,threading
from urllib.request import Request,build_opener,HTTPRedirectHandler
from urllib.parse import urlsplit
from decimal import Decimal
from bitcoin_radar.providers.memes import address
from bitcoin_radar.data.cache import DataCache
TRANSFER='0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
ZERO='0x'+'0'*40
def hexint(v,word=False):
    if not isinstance(v,str) or not re.fullmatch(r'0x[0-9a-fA-F]{64}' if word else r'0x[0-9a-fA-F]{1,64}',v):raise ValueError('invalid hex integer')
    return int(v,16)
def hash32(v):
    if not isinstance(v,str) or not re.fullmatch(r'0x[0-9a-fA-F]{64}',v):raise ValueError('invalid hash')
    return v.lower()
def topic_address(v):
    v=hash32(v)
    if v[2:26]!='0'*24:raise ValueError('invalid indexed address')
    return '0x'+v[26:]
class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
def rpc_transport(url):
    u=urlsplit(url)
    if u.scheme!='https' or not u.hostname or u.username or u.password or u.fragment:raise ValueError('HTTPS RPC endpoint required')
    opener=build_opener(NoRedirect())
    def call(method,params):
        payload=json.dumps(dict(jsonrpc='2.0',id=1,method=method,params=params)).encode()
        with opener.open(Request(url,data=payload,headers={'Content-Type':'application/json'},method='POST'),timeout=12) as r:
            data=r.read(2_000_001)
        if len(data)>2_000_000:raise ValueError('RPC response too large')
        r=json.loads(data)
        if r.get('id')!=1 or r.get('jsonrpc')!='2.0' or 'error' in r or 'result' not in r:raise ValueError('RPC response error')
        return r['result']
    return call
def parse_logs(raw,token,start,end,supply):
    if not isinstance(raw,list) or len(raw)>2000:raise ValueError('log limit exceeded or invalid result')
    rows=[];seen=set()
    for r in raw:
        if r.get('removed') is not False or address('ethereum',r.get('address'))!=token:raise ValueError('unexpected log identity')
        topics=r['topics']
        if len(topics)!=3 or hash32(topics[0])!=TRANSFER:raise ValueError('not standard ERC-20 transfer event')
        a,b=map(topic_address,topics[1:]);amount=hexint(r['data'],True)
        block=hexint(r['blockNumber']);idx=hexint(r['logIndex']);tx=hash32(r['transactionHash']);bh=hash32(r['blockHash'])
        key=(block,idx)
        if not start<=block<=end or key in seen:raise ValueError('log range or duplicate')
        seen.add(key)
        kind='mint_event' if a==ZERO and b!=ZERO else 'burn_event' if b==ZERO and a!=ZERO else 'self_event' if a==b else 'transfer_event'
        share=Decimal(amount)*100/Decimal(supply) if supply else None
        rows.append(dict(block=block,log_index=idx,block_hash=bh,tx=tx,sender=a,recipient=b,raw_amount=str(amount),kind=kind,
                         share_of_end_supply_pct=float(share) if share is not None else None,
                         large_relative_to_supply=amount*1000>=supply if supply else None))
    rows.sort(key=lambda r:(-int(r['raw_amount']),-r['block'],-r['log_index']))
    return rows
def research(call,token,now):
    if hexint(call('eth_chainId',[]))!=1:raise ValueError('wrong chain')
    block=call('eth_getBlockByNumber',['finalized',False])
    end=hexint(block['number']);ts=hexint(block['timestamp']);bh=hash32(block['hash'])
    if not 0<=now-ts<=3600:raise ValueError('stale finalized block')
    start=max(0,end-119);tag=hex(end)
    # Same end block supply for every log; not contemporaneous supply per transfer.
    try:supply=hexint(call('eth_call',[dict(to=token,data='0x18160ddd'),tag]),True)
    except Exception:supply=None
    raw=call('eth_getLogs',[dict(address=token,fromBlock=hex(start),toBlock=tag,topics=[TRANSFER])])
    rows=parse_logs(raw,token,start,end,supply)
    check=call('eth_getBlockByNumber',[tag,False])
    if hash32(check['hash'])!=bh:raise ValueError('block identity changed')
    return dict(status='observed',chain='ethereum',address=token,start_block=start,end_block=end,end_block_epoch=ts,
                event_count=len(rows),large_event_count=sum(r['large_relative_to_supply'] is True for r in rows) if supply else None,
                end_supply_raw=str(supply) if supply is not None else None,events=rows[:50],checked=now,
                scope='Provider-returned ERC-20 Transfer logs in last 120 finalized Ethereum blocks; top 50 by raw amount. Large means >=0.1% of reported end-block total supply, not whale identity or economic value. Mint/burn labels describe zero-address events only. No buy/sell, ownership, exchange flow or complete history inference.')
class TransferResearch:
    def __init__(self,endpoint=None,clock=time.time,call=None):
        self.endpoint=endpoint;self.clock=clock;self.call=call;self.cache=DataCache(16);self.lock=threading.BoundedSemaphore(2)
    def report(self,chain,token):
        if chain!='ethereum':return dict(status='unsupported_chain',events=[])
        token=address(chain,token)
        if not token:raise ValueError('invalid token address')
        if not self.endpoint and not self.call:return dict(status='not_configured',events=[],scope='Set BITCOIN_RADAR_ETH_RPC to a permitted HTTPS Ethereum RPC endpoint on local host.')
        def fetch():
            if not self.lock.acquire(blocking=False):raise RuntimeError('transfer research busy')
            try:return research(self.call or rpc_transport(self.endpoint),token,self.clock())
            finally:self.lock.release()
        try:return self.cache.get(token,120,fetch)
        except Exception as e:return dict(status='unavailable',events=[],error=type(e).__name__)
