"""GET /api/config: the Supabase URL and anon key the data dashboard (web/dashboard.html) reads with.

Both come from Vercel environment variables, so no key is stored in the repository:
  SUPABASE_URL       https://<project-ref>.supabase.co
  SUPABASE_ANON_KEY  the project's anon (public) key; it can only read what the anon role was granted
Never put the service_role key here: this endpoint hands the value to every browser.
"""
import json
import os
from http.server import BaseHTTPRequestHandler


def dashboard_config(environ=os.environ):
    """(status, payload) for /api/config."""
    url = environ.get("SUPABASE_URL", "").strip()
    key = environ.get("SUPABASE_ANON_KEY", "").strip()
    if not url or not key:
        return 503, {"error": "Chưa cấu hình SUPABASE_URL / SUPABASE_ANON_KEY trên Vercel."}
    return 200, {"supabaseUrl": url, "supabaseAnonKey": key}


def write_config(handler, status, payload):
    body = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        write_config(self, *dashboard_config())
