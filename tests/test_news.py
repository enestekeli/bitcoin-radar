import unittest,tempfile
from pathlib import Path
from datetime import datetime,timezone
from news import NewsCollector,parse_feed,group_news,classify
from economic import parse_calendar
NOW=datetime(2026,12,8,15,tzinfo=timezone.utc).timestamp()
RSS=b'<rss><channel><item><title>Bitcoin ETF outflows</title><link>https://example.com/a</link><pubDate>Tue, 08 Dec 2026 14:30:00 GMT</pubDate><description>&lt;b&gt;Example&lt;/b&gt;</description></item></channel></rss>'
class NewsTests(unittest.TestCase):
    def test_parse(self):
        r=parse_feed(RSS,'Media','media',NOW)[0];self.assertEqual(r[7],'Example');self.assertEqual(r[8],'high')
    def test_irrelevant_sec(self):
        self.assertEqual(classify('SEC charges accounting fraud','SEC')[0],'normal')
    def test_bls(self):self.assertEqual(classify('November release','BLS CPI')[0],'high')
    def test_storage(self):
        with tempfile.TemporaryDirectory() as d:
            now=[NOW];c=NewsCollector(lambda *a,**k:RSS,Path(d)/'n.db',clock=lambda:now[0],feeds={'Media':('https://example.com','media')})
            c.poll();first=c.report()['news'][0]['first_seen'];now[0]+=60;c.poll()
            self.assertEqual(c.report()['news'][0]['first_seen'],first)
            self.assertEqual(len(c.report()['news']),1)
            now[0]+=181;self.assertEqual(c.report()['missing'],['Media'])
    def test_dedup(self):
        a=dict(title='Bitcoin ETF outflows',published_epoch=NOW,source='A',tier='media',link='https://a.com',first_seen=NOW,priority='high',impact='test')
        b=dict(a,source='B',link='https://b.com')
        g=group_news([a,b],NOW)
        self.assertEqual(len(g),1);self.assertEqual(len(g[0]['evidence']),2)
    def test_failed_source(self):
        with tempfile.TemporaryDirectory() as d:
            c=NewsCollector(lambda *a,**k:b'bad',Path(d)/'n.db',clock=lambda:NOW,feeds={'X':('https://example.com','media')})
            c.poll();self.assertEqual(c.report()['missing'],['X'])
    def test_calendar(self):
        raw=b'BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nSUMMARY:Consumer Price Index\r\nDTSTART;TZID=America/New_York:20261209T083000\r\nEND:VEVENT\r\nEND:VCALENDAR'
        x=parse_calendar(raw,NOW)
        self.assertEqual(x[0]['time'],'2026-12-09T13:30:00+00:00')
    def test_calendar_floating(self):
        raw=b'BEGIN:VCALENDAR\nBEGIN:VEVENT\nSUMMARY:Consumer Price Index\nDTSTART:20261209T083000\nEND:VEVENT\nEND:VCALENDAR'
        self.assertEqual(parse_calendar(raw,NOW),[])

    def test_bls_hyphen_timezone(self):
        raw=b'BEGIN:VCALENDAR\nBEGIN:VEVENT\nSUMMARY:Consumer Price Index\nDTSTART;TZID=US-Eastern:20261210T083000\nEND:VEVENT\nEND:VCALENDAR'
        self.assertEqual(parse_calendar(raw,NOW)[0]['time'],'2026-12-10T13:30:00+00:00')
