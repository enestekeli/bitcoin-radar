"""Pinned, provenance-labelled official FOMC schedule; regular meeting times tentative."""
from datetime import datetime,date,time,timedelta,timezone
from zoneinfo import ZoneInfo
CALENDAR='https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm'
DEC='https://www.federalreserve.gov/newsevents/2026-december.htm'
REVISION='https://www.federalreserve.gov/newsevents/pressreleases/monetary20261112a.htm'
REVIEWED='2026-12-08'
REGULAR=('2026-12-09','2027-01-27','2027-03-17','2027-04-28','2027-06-09','2027-07-28','2027-09-15','2027-11-17')
STRATEGY_ONLY='2027-10-27'
def schedule(now):
    zone=ZoneInfo('America/New_York');today=datetime.fromtimestamp(now,zone).date()
    available=date(2026,12,8)<=today<=date(2027,12,31)
    events=[]
    if available:
        for day in REGULAR:
            for title,h,m in [('FOMC politika kararı',14,0),('FOMC basın toplantısı',14,30)]:
                dt=datetime.combine(date.fromisoformat(day),time(h,m),zone);ts=dt.timestamp()
                if now-3600<=ts<=now+30*86400:
                    events.append(dict(title=title,epoch=ts,time=dt.astimezone(timezone.utc).isoformat(),source='Federal Reserve',link=DEC if day.startswith('2026') else REVISION,priority='high',tentative=not day.startswith('2026'),schedule_basis='published meeting date; regular release-time convention' if not day.startswith('2026') else 'published monthly calendar'))
    return dict(available=available,events=sorted(events,key=lambda x:x['epoch']),reviewed=REVIEWED,source=CALENDAR,revision=REVISION,
                strategy_only=dict(date=STRATEGY_ONLY,description='Strategy discussion; no policy decision scheduled',link=REVISION),
                scope='Pinned schedule reviewed 2026-12-08; not a live calendar feed. 2027 times are tentative; October strategy-only meeting has no assumed rate announcement.')
