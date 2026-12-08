"""Opt-in local Ollama explanation. The model has no tools or order access."""
import json,os,re
from urllib.request import Request,urlopen
URL='http://127.0.0.1:11434/api/generate'
def explain(report,model=None,transport=None):
    model=model or os.environ.get('BITCOIN_RADAR_OLLAMA_MODEL','')
    if not model:return dict(status='disabled',text=None)
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:/-]{0,100}',model):raise ValueError('invalid local model name')
    # Exclude external headline text, URLs and free-form source messages.
    # Model only receives constrained numerical observations and deterministic labels.
    allowed={'interval','price','rsi','atr_pct','age_ms','bullish','bearish','mixed','regime','imbalance','spread_bps','buy_share','delta_quote','funding','basis_bps','open_interest_btc','high_priority_count'}
    facts=dict(assessment=report['assessment'],interval=report['interval'],technical_bias=report['technical_bias'],
               evidence=[dict(id=e['id'],direction=e['direction'],values={k:v for k,v in e['values'].items() if k in allowed}) for e in report['evidence']],
               conflict_ids=[dict(a=c['a'],b=c['b']) for c in report['conflicts']],missing_count=len(report['missing']),
               risk_score=report['risk']['score'],risk_level=report['risk']['level'])
    prompt='Türkçe, kısa ve temkinli bir araştırma özeti yaz. Yalnızca verilen gözlemleri açıkla; işlem emri, fiyat hedefi, garanti, olasılık veya yeni sayı üretme. Veri yetersizse bunu açıkça belirt. Kanıt kimliklerini kullan. Veriler: '+json.dumps(facts,ensure_ascii=False,allow_nan=False)
    payload=dict(model=model,prompt=prompt,stream=False,options=dict(temperature=.1,num_predict=350),think=False)
    def send(data):
        req=Request(URL,data=json.dumps(data).encode(),headers={'Content-Type':'application/json'},method='POST')
        with urlopen(req,timeout=45) as r:
            raw=r.read(1000001)
            if len(raw)>1000000:raise ValueError('model response exceeds limit')
            return json.loads(raw)
    try:
        raw=(transport or send)(payload)
        text=raw.get('response')
        if not isinstance(text,str) or not text.strip() or len(text)>5000:raise ValueError('invalid model output')
        return dict(status='generated_unverified',text=text.strip(),model=model,caveat='Model anlatımı doğrulanmamıştır; sayısal rapor ve ihtiyat koşulları değişmez.')
    except Exception as e:return dict(status='unavailable',text=None,error=type(e).__name__)
