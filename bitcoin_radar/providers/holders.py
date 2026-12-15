"""Provider-reported holder snapshots, not transfer or common-ownership analysis."""
from math import isfinite
def snapshot(chain,raw,normalize):
    entries=raw.get('holders')
    empty=dict(status='unavailable',accounts=[],top1_share=None,top5_share=None,reported_share=None)
    if not isinstance(entries,list) or not entries:return empty
    accounts=[];seen=set()
    for h in entries[:100]:
        if not isinstance(h,dict):return empty
        key=normalize(chain,h.get('token_account') if chain=='solana' else h.get('address'))
        try:p=float(h['percent'])
        except (KeyError,ValueError,TypeError,OverflowError):return empty
        if not key or key in seen or not isfinite(p) or not 0<=p<=1:return empty
        seen.add(key);accounts.append(dict(address=key,share=p))
    if sum(a['share'] for a in accounts)>1.000001:return empty
    accounts.sort(key=lambda a:(-a['share'],a['address']))
    return dict(status='reported',accounts=accounts,top1_share=accounts[0]['share'],
                top5_share=sum(a['share'] for a in accounts[:5]) if len(accounts)>=5 else None,
                reported_share=sum(a['share'] for a in accounts),scope='Provider-reported accounts, potentially including liquidity pools, lockers and exchanges; Solana token accounts are not unique owners.')
def compare(old,new):
    if not old or old.get('status')!='reported' or new.get('status')!='reported':return None
    a={x['address']:x['share'] for x in old['accounts']};b={x['address']:x['share'] for x in new['accounts']}
    changes=[dict(address=k,previous_share=a[k],current_share=b[k],change_pp=(b[k]-a[k])*100) for k in a.keys()&b.keys()]
    changes.sort(key=lambda x:(-abs(x['change_pp']),x['address']))
    return dict(matched=len(changes),newly_reported=len(b.keys()-a.keys()),no_longer_reported=len(a.keys()-b.keys()),
                changes=changes[:10],scope='Share changes among matched reported accounts only; transfers, new ownership, purchases and sales not inferred.')
