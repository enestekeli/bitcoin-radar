"""Validate inline browser JS syntax without executing remote calls."""
from html.parser import HTMLParser
from pathlib import Path
import tempfile,subprocess

class Scripts(HTMLParser):
    def __init__(self):
        super().__init__();self.current=None;self.scripts=[];self.ids=set()
    def handle_starttag(self,tag,attrs):
        attrs=dict(attrs)
        if 'id' in attrs:
            if attrs['id'] in self.ids:raise ValueError('duplicate HTML id '+attrs['id'])
            self.ids.add(attrs['id'])
        if tag=='script' and 'src' not in attrs:self.current=[]
    def handle_data(self,data):
        if self.current is not None:self.current.append(data)
    def handle_endtag(self,tag):
        if tag=='script' and self.current is not None:
            self.scripts.append(''.join(self.current));self.current=None

def main():
    p=Scripts();p.feed((Path(__file__).resolve().parents[1]/'index.html').read_text(encoding='utf-8'))
    if not p.scripts:raise ValueError('inline script missing')
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/'terminal.js';path.write_text('\n'.join(p.scripts),encoding='utf-8')
        subprocess.run(['node','--check',str(path)],check=True)
    print('Frontend JavaScript syntax and HTML IDs: OK')
if __name__=='__main__':main()
