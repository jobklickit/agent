"""End to end against fake jobdata, a fake app and a fake model on localhost: make test"""

import json
import os
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

seen = {"searches": [], "callbacks": [], "prompts": []}
app = {"ai_matching": True, "excluded_terms": ["Consulting"], "material": {"skills": "Python"},
       "not_wanted": "- Senior Dev (ACME, Berlin): zu senior", "liked": ["Werkstudent Python"], "disliked": []}


def hits(prefix, n=30):
    return [{"id": f"{prefix}{i}", "title": f"{prefix} job {i}", "company_name": "ACME", "location_text": "Berlin",
             "snippet": "…"} for i in range(n)]


class Fake(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/api/v1/agent/context":  # the app
            assert self.headers["Authorization"] == "Bearer s3cret"
            return self.reply(app)
        assert self.headers["X-API-Key"] == "data-key"  # jobdata
        seen["searches"].append(params := parse_qs(url.query))
        q = params["q"][0]
        if q == "refused" or len(params.get("excluded_text", [])) > 10:
            return self.reply({"detail": "unknown place"}, 422)
        self.reply({"results": hits(q), "candidate_count": 30})

    def do_POST(self):  # the app's callback
        assert self.headers["Authorization"] == "Bearer s3cret"
        seen["callbacks"].append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        self.reply({"created": 7})

    def reply(self, data, status=200):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def serve(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}"


fake = serve(Fake)
os.environ.update(AGENT_SECRET="s3cret", JOBDATA_API_KEY="data-key", JOBDATA_URL=fake, APP_URL=fake,
                  AGENT_LLM_API_KEY="llm-key", AGENT_DB=os.path.join(tempfile.mkdtemp(), "agent.sqlite3"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import agent  # noqa: E402  (reads the environment on import)

model = {"variants": ["Softwareentwicklung Werkstudent"], "fail": False}


def completion(*, response_format, messages, **kwargs):
    """The fake model: plans the variants above, judges listing 0 passt, 1 nein, the rest vielleicht."""
    if model["fail"]:
        raise RuntimeError("provider down")
    prompt = messages[0]["content"]
    seen["prompts"].append(prompt)
    if response_format is agent.QueryPlan:
        out = {"reason": "r", "q_variants": model["variants"], "excluded_text": ["Senior"]}
    else:
        ids = [line.split(":")[0] for line in prompt.split("snippet):\n")[1].splitlines()]
        fits = {"0": "passt", "1": "nein"}
        out = {"items": [{"id": i, "fit": fits.get(i, "vielleicht"), "reason": f"Grund {i}"} for i in ids]}
    return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(parsed=None, content=json.dumps(out)))])


agent.completion = completion
with agent.db() as conn:
    conn.executescript(agent.SCHEMA)
base = serve(agent.Handler)


def call(method, path, body=None, token="s3cret"):
    request = Request(base + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                      headers={"Authorization": f"Bearer {token}"})
    try:
        with urlopen(request) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.load(exc)


# Pure helpers
assert agent.clean_query("https://data.jobklick.it/?q=Werkstudent&page=3&job=x&locations=Berlin") == \
    "q=Werkstudent&locations=Berlin"
assert agent.clean_query("q=Koch&sort=last_seen") == "q=Koch&sort=newest"
assert agent.is_due({"last_run": None, "every_hours": 24}, 0)
assert not agent.is_due({"last_run": 1000, "every_hours": 1}, 1000 + 3599)
assert agent.is_due({"last_run": 1000, "every_hours": 1}, 1000 + 3600)
capped = parse_qs(agent.variant("q=a&excluded_text=x", q="b", excluded=[f"w{i}" for i in range(15)] + ["X"]))
assert capped["q"] == ["b"] and len(capped["excluded_text"]) == 10 and capped["excluded_text"][0] == "x"

# API: auth, validation, owners
assert call("GET", "/health", token="")[0] == 200
assert call("GET", "/watches?owner=1", token="wrong")[0] == 401
assert call("POST", "/watches", {"owner": "1", "query": "page=2"})[0] == 400  # no actual filter
assert call("POST", "/watches", {"owner": "1", "query": "q=x", "every_hours": 0})[0] == 400
status, watch = call("POST", "/watches", {"owner": "1", "brief": "Werkstudent Python, gern remote",
                                          "query": "?q=Python"})
assert status == 201 and watch["every_hours"] == 24 and watch["name"] == "Werkstudent Python, gern remote", watch
assert call("GET", "/watches?owner=2")[1]["watches"] == []  # other owners see nothing
assert call("POST", f"/watches/{watch['id']}/run?owner=2")[0] == 404

# A manual run with AI: saved query + 1 variant, profile and learned exclusions applied, judged, nein dropped.
status, ran = call("POST", f"/watches/{watch['id']}/run?owner=1")
assert status == 200 and not seen["callbacks"], ran
first, second = seen["searches"]
assert first["q"] == ["Python"] and second["q"] == ["Softwareentwicklung Werkstudent"]
assert first["excluded_text"] == ["Consulting", "Senior"]  # profile terms in code, the model's from discard reasons
assert "Werkstudent Python, gern remote" in seen["prompts"][0] and "zu senior" in seen["prompts"][0]
assert len(ran["hits"]) == 24 and ran["hits"][0]["fit"] == "passt" and ran["hits"][0]["fit_reason"] == "Grund 0"
assert {h["fit"] for h in ran["hits"][1:]} == {"vielleicht"} and "Python job 1" not in [h["title"] for h in ran["hits"]]

# The scheduled run: the 25 judged ones are seen, so only new ids go to the model and the app.
agent.run(dict(watch))
callback = seen["callbacks"][0]
assert callback["owner"] == "1" and callback["watch_id"] == watch["id"]
judged = seen["prompts"][-1].split("snippet):\n")[1]
assert "Python job 0 |" not in judged and "Python job 25 |" in judged  # nothing judged twice
assert call("GET", "/watches?owner=1")[1]["watches"][0]["last_count"] == 7  # the app's "created"

# Variants jobdata refuses are skipped.
model["variants"] = ["refused"]
seen["searches"].clear()
assert call("POST", f"/watches/{watch['id']}/run?owner=1")[0] == 200
assert [s["q"][0] for s in seen["searches"]] == ["Python", "refused"]

# Model down: the plain search, unjudged. No consent: no model call at all.
model["fail"] = True
status, other = call("POST", "/watches", {"owner": "1", "query": "q=Data"})
status, ran = call("POST", f"/watches/{other['id']}/run?owner=1")
assert status == 200 and len(ran["hits"]) == 25 and "fit" not in ran["hits"][0]
model["fail"], app["ai_matching"], calls = False, False, len(seen["prompts"])
status, third = call("POST", "/watches", {"owner": "1", "query": "q=ML"})
status, ran = call("POST", f"/watches/{third['id']}/run?owner=1")
assert status == 200 and len(ran["hits"]) == 25 and len(seen["prompts"]) == calls

# Fixed workers: a search already queued or running is joined, never queued twice; a full queue refuses manual runs.
gate = threading.Event()
real_run = agent.run
agent.run = lambda watch, callback=True: (gate.wait(5), ([], ""))[1]
held = [agent.dispatch({"id": 1000 + n}) for n in range(agent.WORKERS)]  # every worker busy
assert agent.dispatch({"id": 1000}) is held[0]
waiting = [agent.dispatch({"id": 2000 + n}) for n in range(agent.MANUAL_QUEUE)]
assert agent.busy() and call("POST", f"/watches/{third['id']}/run?owner=1")[0] == 503
gate.set()
for future in held + waiting:
    future.result(5)
assert not agent.busy() and not agent.queued
agent.run = real_run
# A reused id is a different search: never joined (SQLite hands out a deleted highest id again).
assert agent.identity({"id": 7, "owner": "1", "created_at": 1.0}) != agent.identity({"id": 7, "owner": "2", "created_at": 2.0})

# Limit per owner, delete (its seen rows go with it)
for n in range(2):
    assert call("POST", "/watches", {"owner": "1", "query": f"q={n}"})[0] == 201
assert call("POST", "/watches", {"owner": "1", "query": "q=six"})[0] == 400
assert call("DELETE", f"/watches/{watch['id']}?owner=1")[0] == 200
with agent.db() as conn:
    assert not conn.execute("select count(*) from seen where watch_id=?", (watch["id"],)).fetchone()[0]
print("ok")
