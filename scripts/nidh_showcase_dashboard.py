"""Read-only local showcase for the NIDH API. Standard library only.
Run: py scripts/nidh_showcase_dashboard.py
The server listens on 127.0.0.1:8099 and proxies only permitted GET endpoints.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, quote
import argparse, json, socket, os

HERE = Path(__file__).resolve().parent
ALLOWED = {
    '/api/health': '/health',
    '/api/coverage': '/coverage',
    '/api/sensors/stats': '/sensors/stats',
    '/api/sensors/alerts': '/sensors/alerts?limit=40',
}

def national_read_key():
    """Server-side only: read the local mock analyst key without exposing it to the browser."""
    key = os.environ.get('NIDH_NATIONAL_KEY', '').strip()
    if key:
        return key
    env_file = HERE.parent / '.env'  # .../NIDH_Project/.env
    if not env_file.is_file():
        return ''
    for raw in env_file.read_text(encoding='utf-8-sig').splitlines():
        line = raw.strip()
        if line.startswith('#') or '=' not in line:
            continue
        name, value = line.split('=', 1)
        if name.strip() == 'NIDH_NATIONAL_KEY':
            return value.strip().strip('"').strip("'")
    return ''


class Handler(BaseHTTPRequestHandler):
    server_version = 'NIDH-Showcase/1.1'
    def do_GET(self):
        target = urlsplit(self.path)
        path = target.path
        if path in ('/', '/index.html'):
            try:
                html = (HERE/'nidh_showcase.html').read_bytes()
                self.send_response(200)
                self.send_header('Content-Type','text/html; charset=utf-8')
                self.send_header('Cache-Control','no-store')
                self.send_header('Content-Length',str(len(html)))
                self.end_headers()
                self.wfile.write(html)
            except FileNotFoundError:
                self.send_json(500, {'error':'Dashboard HTML file missing'})
            return
        dest = ALLOWED.get(path)
        if not dest and path.startswith('/api/batches/'):
            key=path[len('/api/batches/'):]
            # Limit batch-key forwarding to simple, predictable identifiers.
            if key and len(key) <= 160 and all(ch.isascii() and (ch.isalnum() or ch in '-_.') for ch in key):
                dest='/batches/'+quote(key, safe='-_.')
        if dest is None:
            self.send_json(404, {'error':'Unknown read-only endpoint'})
            return
        try:
            headers = {'Accept':'application/json'}
            if path == '/api/coverage':
                key = national_read_key()
                if not key:
                    self.send_json(503, {'error':'National read key missing in project .env; vaccination districts unavailable'})
                    return
                headers['X-NIDH-Key'] = key
            req=Request(self.server.gateway + dest, headers=headers)
            with urlopen(req, timeout=12) as resp:
                payload=resp.read(2_000_000)
                self.send_response(resp.status)
                self.send_header('Content-Type','application/json; charset=utf-8')
                self.send_header('Cache-Control','no-store')
                self.send_header('Content-Length',str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
        except HTTPError as e:
            self.send_json(e.code, {'error':'NIDH API returned HTTP '+str(e.code)})
        except (URLError, TimeoutError, OSError) as e:
            self.send_json(502, {'error':'Cannot reach existing NIDH gateway on :8080'})
    def send_json(self,status,value):
        body=json.dumps(value).encode()
        self.send_response(status)
        self.send_header('Content-Type','application/json; charset=utf-8')
        self.send_header('Cache-Control','no-store')
        self.send_header('Content-Length',str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, format, *args):
        if self.path not in ('/api/health',):
            super().log_message(format,*args)

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--port',type=int,default=8099)
    p.add_argument('--gateway',default='http://127.0.0.1:8080')
    a=p.parse_args()
    if not (1024 <= a.port <= 65535):
        raise SystemExit('Port must be between 1024 and 65535')
    with ThreadingHTTPServer(('127.0.0.1',a.port),Handler) as httpd:
        httpd.gateway=a.gateway.rstrip('/')
        print('NIDH colourful dashboard: http://127.0.0.1:%d' % a.port, flush=True)
        print('Read-only; connects to existing NIDH gateway %s' % a.gateway, flush=True)
        print('Keep this PowerShell window open. Press Ctrl+C to stop.',flush=True)
        try: httpd.serve_forever(poll_interval=.2)
        except KeyboardInterrupt: print('\nDashboard stopped.')

if __name__=='__main__': main()
