"""BLS official iCalendar releases, preserving explicit time zones."""
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
import re, threading,time
URL='https://www.bls.gov/schedule/news_release/bls.ics'
def parse_calendar(raw,now):
    text=raw.decode('utf-8-sig')
    text=re.sub(r'\r?\n[ \t]','',text)
    if 'BEGIN:VCALENDAR' not in text:raise ValueError('invalid calendar')
    result=[]
    for block in re.findall(r'BEGIN:VEVENT\r?\n(.*?)END:VEVENT',text,re.S):
        fields={}
        for line in block.splitlines():
            if ':' in line:
                k,v=line.split(':',1);fields[k]=v
        title=fields.get('SUMMARY','').replace(r'\,',',').replace(r'\;',';')
        if not re.search(r'consumer price index|producer price index|employment situation|job openings|employment cost index',title,re.I):continue
        if fields.get('STATUS')=='CANCELLED':continue
        if any(k.startswith(('RRULE','RECURRENCE-ID')) for k in fields):continue
        key=next((k for k in fields if k.split(';')[0]=='DTSTART'),None)
        if not key:continue
        value=fields[key]
        if value.endswith('Z'):
            dt=datetime.strptime(value,'%Y%m%dT%H%M%SZ').replace(tzinfo=timezone.utc)
        elif 'TZID=' in key and 'T' in value:
            zone=key.split('TZID=',1)[1].split(';')[0].strip('"')
            if zone in ('Eastern Standard Time','US/Eastern','US-Eastern'):zone='America/New_York'
            dt=datetime.strptime(value,'%Y%m%dT%H%M%S').replace(tzinfo=ZoneInfo(zone))
        else:continue # no guessing floating or all-day times
        ts=dt.timestamp()
        if now-3600<=ts<=now+30*86400:
            result.append(dict(title=title,time=dt.astimezone(timezone.utc).isoformat(),epoch=ts,source='BLS',link=URL,priority='high'))
    return sorted(result,key=lambda x:x['epoch'])

class EconomicCalendar:
    def __init__(self,get,clock=time.time):
        self.get=get;self.clock=clock;self.lock=threading.Lock();self.checked=None;self.events=[];self.error=None
    def report(self):
        with self.lock:
            now=self.clock()
            if self.checked is None or now-self.checked>900:
                self.checked=now
                try:self.events=parse_calendar(self.get(URL,raw=True),now);self.error=None
                except Exception as e:self.events=[];self.error=type(e).__name__
            from bitcoin_radar.providers.fomc import schedule
            fed=schedule(now)
            events=sorted([x for x in self.events if x['epoch']>=now-3600]+fed['events'],key=lambda x:x['epoch'])
            return dict(events=events,checked=self.checked,error=self.error,available=self.error is None,fomc=fed,
                        imminent=[x for x in events if -900<=x['epoch']-now<=1800])
