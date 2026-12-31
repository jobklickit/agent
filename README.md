# jobklick.it job agent

agent.jobklick.it: runs saved [data.jobklick.it](https://data.jobklick.it) searches on a schedule and hands new
hits to the app (app.jobklick.it), which shows them under "Neu" → "Jobs auswählen". Users set up their search agents
with the app's AI there; this service stores and runs them. On each run a small model (Claude Haiku by default,
any provider any-llm supports) adds search texts the saved one misses, learns title words to avoid from the jobs the
user discarded, and judges every new hit (passt / vielleicht / nein, with a reason shown on the card). The model only
runs for users with "KI-Abgleich" on in the app; the costs are the operator's (capped: 5 agents per user, ≤ 2 model
calls per run). One file, SQLite, any-llm.

The API is documented at the top of `src/agent.py`. A watch's `query` is exactly jobdata's `/api/v1/search` query
string (the app sends the search the user just ran), so any jobdata filter works without changes here.

```sh
make test                                             # end to end against fake jobdata, app and model
cp .env.example .env && make dev                      # local, on 127.0.0.1:8002
```

The data volume `agent-data` holds `agent.sqlite3`; losing it loses the saved agents, not jobs or suggestions.

## License

[PolyForm Noncommercial 1.0.0](LICENSE.md): use, change and share it for any noncommercial purpose. Commercial use needs
permission.
