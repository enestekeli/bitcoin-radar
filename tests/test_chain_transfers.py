import unittest
from chain_transfers import research,parse_logs,TransferResearch,TRANSFER
A='0x'+'a'*40;B='0x'+'b'*40;C='0x'+'c'*40;H='0x'+'1'*64;T='0x'+'2'*64
def word(n):return '0x'+format(n,'064x')
def topic(a):return '0x'+'0'*24+a[2:]
def event(**kw):
    r=dict(address=A,removed=False,topics=[TRANSFER,topic(B),topic(C)],data=word(1000),blockNumber=hex(1000),logIndex='0x0',transactionHash=T,blockHash=H);r.update(kw);return r
def call(method,params):
    if method=='eth_chainId':return '0x1'
    if method=='eth_getBlockByNumber':return dict(number=hex(1000),timestamp=hex(1800000000),hash=H)
    if method=='eth_call':return word(1000000)
    if method=='eth_getLogs':return [event()]
    raise AssertionError(method)
class TransferTests(unittest.TestCase):
    def test_large_and_range(self):
        x=research(call,A,1800000001);self.assertEqual(x['start_block'],881)
        self.assertEqual(x['large_event_count'],1);self.assertEqual(x['events'][0]['raw_amount'],'1000')
        self.assertEqual(x['events'][0]['kind'],'transfer_event')
    def test_removed_or_duplicate(self):
        for logs in ([event(removed=True)],[event(),event()],[event(address=B)]):
            with self.assertRaises(ValueError):parse_logs(logs,A,881,1000,1000000)
    def test_zero_address(self):
        r=parse_logs([event(topics=[TRANSFER,topic('0x'+'0'*40),topic(C)])],A,881,1000,None)
        self.assertEqual(r[0]['kind'],'mint_event');self.assertIsNone(r[0]['large_relative_to_supply'])
    def test_wrong_chain(self):
        with self.assertRaises(ValueError):research(lambda *a:'0x38',A,1800000001)
    def test_not_configured(self):
        self.assertEqual(TransferResearch().report('ethereum',A)['status'],'not_configured')
        self.assertEqual(TransferResearch().report('solana',A)['status'],'unsupported_chain')
    def test_cache(self):
        x=TransferResearch(call=call,clock=lambda:1800000001)
        self.assertEqual(x.report('ethereum',A)['status'],'observed')
        self.assertEqual(x.report('ethereum',A)['event_count'],1)
        self.assertEqual(x.cache.stats()['hits'],1)
