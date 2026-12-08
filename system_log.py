"""Bounded local diagnostic logging; never log URLs, payloads, or exception messages."""
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import time,threading
LOG=logging.getLogger('bitcoin_radar')
LOCK=threading.Lock()
def configure(root):
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    with LOCK:
        if LOG.handlers:return
        h=RotatingFileHandler(root/'radar.log',maxBytes=2_000_000,backupCount=3,encoding='utf-8')
        h.setFormatter(logging.Formatter('%(asctime)sZ %(levelname)s %(message)s'))
        h.formatter.converter=time.gmtime
        LOG.addHandler(h);LOG.setLevel(logging.INFO);LOG.propagate=False
def event(component,state,error=None):
    # Callers supply fixed component/state identifiers, not raw upstream messages.
    safe=lambda s:''.join(c for c in str(s)[:80] if c.isascii() and (c.isalnum() or c in '_-'))
    LOG.log(logging.WARNING if error else logging.INFO,'%s %s %s',safe(component),safe(state),safe(error) if error else '')
