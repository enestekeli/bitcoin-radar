"""Sampled visible liquidity clusters; disappearance is not proof of cancellation or spoofing."""
from decimal import Decimal
from statistics import median
from time import monotonic

class WallTracker:
    def __init__(self,clock=monotonic,band_bps=20,bucket='10',minimum_quote=100000,max_gap=2):
        self.clock=clock; self.band=Decimal(str(band_bps))/10000; self.bucket=Decimal(bucket)
        self.minimum=Decimal(str(minimum_quote)); self.max_gap=max_gap
        self.reset()

    def reset(self):
        self.previous={}; self.last=None

    def update(self,bids,asks,covered):
        now=self.clock()
        if not covered or not bids or not asks:
            self.reset(); return dict(available=False,walls=[],disappearances=[])
        if self.last is not None and not 0<=now-self.last<=self.max_gap:self.reset()
        mid=(max(bids)+min(asks))/2
        low,high=mid*(1-self.band),mid*(1+self.band)
        current={}; visible={}; lower=int(low//self.bucket);upper=int(high//self.bucket)
        # Only full buckets inside the covered price band; exclude buckets crossing the spread.
        for side,levels in [('bid',bids),('ask',asks)]:
            sums={}
            for p,q in levels.items():
                if not low<=p<=high:continue
                k=int(p//self.bucket); start=k*self.bucket; end=start+self.bucket
                if start<low or end>high or (side=='bid' and end>mid) or (side=='ask' and start<mid):continue
                sums[k]=sums.get(k,Decimal(0))+p*q
            # Compare each bucket with other visible buckets, never itself.
            for k,q in sums.items():
                peers=[v for j,v in sums.items() if j!=k]
                threshold=max(self.minimum,median(peers)*4) if peers else self.minimum
                key=(side,k);visible[key]=q
                if q>=threshold:
                    old=self.previous.get(key)
                    first=old['first'] if old else now
                    current[key]=dict(first=first,quote=q)
        disappeared=[]
        for (side,k),old in self.previous.items():
            start=k*self.bucket;end=start+self.bucket
            still_inside=start>=low and end<=high and (end<=mid if side=='bid' else start>=mid)
            remaining=visible.get((side,k),Decimal(0))
            if (side,k) not in current and still_inside and now-old['first']<=10 and remaining<=old['quote']*Decimal('.2'):
                disappeared.append(dict(side=side,lower=float(start),previous_quote=float(old['quote']),remaining_quote=float(remaining),observed_seconds=now-old['first'],reason='rapid visible liquidity reduction; executions/cancellations not distinguished'))
        walls=[dict(side=s,lower=float(k*self.bucket),upper=float((k+1)*self.bucket),quote=float(v['quote']),observed_seconds=now-v['first']) for (s,k),v in current.items()]
        self.previous=current;self.last=now
        return dict(available=True,walls=sorted(walls,key=lambda w:-w['quote'])[:12],disappearances=disappeared[:12],scope='sampled complete price buckets, not spoofing confirmation')
