"""Additional transparent, deliberately uncalibrated risk flags."""
def enrich_risk(risk,frame,flow,futures):
    result=dict(risk); reasons=list(risk['reasons']); extra=[]
    def flag(points,reason):
        extra.append(dict(points=points,reason=reason))
    if flow:
        w=flow['windows'].get('60')
        if w and w['complete'] and w['count']>=20 and w['taker_buy_share'] is not None:
            share=w['taker_buy_share']
            if (frame['direction']=='bullish' and share<.35) or (frame['direction']=='bearish' and share>.65):
                flag(15,'60 sn gerçekleşen agresif işlem akışı trende ters')
        short=flow['windows'].get('15')
        if w and short and w['complete'] and short['complete'] and min(w['count'],short['count'])>=20:
            a,b=w['taker_buy_share'],short['taker_buy_share']
            if a is not None and b is not None and abs(a-b)>.35:
                flag(10,'Kısa vadeli alış/satış baskısı hızla değişiyor')
    structure=frame.get('structure',{})
    recent={x['t'] for x in frame.get('candles',[])[-3:]}
    if any(e['kind'] in ('SWEEP','CHOCH') and e['t'] in recent and e['side']!=frame['direction'] for e in structure.get('events',[])):
        flag(10,'Son üç mumda ana trende ters yapı değişimi veya likidite süpürmesi adayı')
    if frame.get('regime',{}).get('name')=='volatile':flag(10,'Olağandışı volatilite rejimi')
    if futures:
        if abs(futures['last_funding_rate'])>.001:flag(10,'Mutlak funding yüksek; kaldıraçlı piyasa riski')
        if abs(futures['basis_bps'])>30:flag(10,'Vadeli mark/index farkı geniş')
    score=min(100,risk['score']+sum(x['points'] for x in extra))
    result.update(score=score,reasons=reasons+extra,level='incomplete' if risk['level']=='incomplete' else 'high' if score>=60 else 'medium' if score>=30 else 'low')
    return result
