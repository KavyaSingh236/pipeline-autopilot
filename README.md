# Pipeline Autopilot

An autonomous data-reliability platform. A daily Google Trends feed (BigQuery public data) arrives with defects, AI agents diagnose and repair them using real engineering tools, an AI ETL engineer builds the Silver and Gold layers, and every decision is independently validated and written to an audit log.

Stack: React dashboard (Netlify), FastAPI + WebSockets (Render), PostgreSQL (Neon), Groq and Gemini (free tiers), LangGraph, DuckDB, Polars, Pandera, dbt, DSPy (offline).

## How it works

```
source feed ──► Autopilot (detect → diagnose → repair) ──► AI ETL (Bronze → Silver → Gold) ──► reconciled, audited data
 (dirty)         Detective + Recovery agents                 ETL engineer agent + tools           Postgres + audit log
```

1. **Chaos agent (simulation).** Invents a realistic defect in the *incoming source data* (shifted ranks, padded IDs, renamed columns, duplicated pages, ...). There is no fault list: it studies the dataset profile and writes its own DuckDB SQL, which really runs. The ground truth is the computed diff, hidden from the other agents.
2. **Detective agent (LangGraph).** Investigates with read-only tools: stage logs, schema, Polars profile, Pandera contract check, DuckDB queries, comparison against the source snapshot, dbt tests. Submits an evidence-backed diagnosis.
3. **Fix council + Recovery agent (LangGraph).** The defective step stays deployed, so the fix must be cleaning SQL on the damaged output. First a council step is shown the damaged-vs-source evidence and writes three different candidate corrections; each is tested on a throw-away copy of the pipeline against the independent validator (and a next-batch dry run), and the first that passes is deployed. If none passes, the Recovery agent takes over with the tested candidates' failures as evidence, for up to three rounds. Validated fixes are remembered (in memory, per process) and shown as worked examples for later incidents.
4. **Independent validator decides success, never the AI.** DuckDB reconciliation against the source snapshot + Pandera contracts + real dbt tests + a dry run of the next batch (does the cause still exist?). Only then is an incident labelled `AGENT_FIXED`.
5. **Safety fallback.** If the AI cannot fix a defect (for example data was destroyed), the last good checkpoint rows are restored automatically, with no human step. It is labelled `SAFETY_FALLBACK` (shown as *contained*) and is never counted as an AI fix.
6. **AI ETL engineer (LangGraph).** For every batch, a tool-using agent profiles the validated Bronze data, writes the Silver and Gold SQL itself, and tests it in a sandbox against an independent reference and Pandera contract. Validated SQL is cached and re-verified on later batches, so the LLM is only called when needed. The result is published only if Postgres reconciliation also passes; otherwise the fixed, validated SQL runs and the activity trace says so. A second step writes plain-English analytics from AI-written queries; numbers not present in the query results are dropped.
7. **Your own database (Database Settings).** After signing in, a user can connect any Postgres database (Neon, Supabase, RDS, ...) and choose one table. It is protected by a second lock, the *company password*. The same Bronze → Silver → Gold layers are built for that table by an AI ETL engineer that writes and verifies its own SQL. Real problems (null spikes, duplicates, out-of-range values, padded text, type or schema changes, row-count drops) are detected against the last good profile, an AI engineer writes a correction that is tested on the batch, and it is published only if the same checks then pass; otherwise the batch is held back and the last good data stays (labelled, not an AI fix). The chaos agent is locked off for company data: only real incidents exist there.
8. **Audit log and reports.** Every incident records the diagnosis, the AI's own description of the fix, all tool calls, the validator verdict, LLM usage and the revealed ground truth.

## Sign-in and database settings

- **Sign-in:** one administrator account from environment variables (`ADMIN_EMAIL`, `ADMIN_PASSWORD`). The API and the live WebSocket require a signed-in session (12 hour signed token, `AUTH_SECRET`). Failed sign-ins are rate limited. Only `/api/health`, sign-in and the token-protected weekly-report trigger are public.
- **Company password (`SETTINGS_PASSCODE`):** required to test, change or reset the monitored database. It is separate from the sign-in password and is rate limited.
- **Company connection string:** encrypted (Fernet, key derived from `SETTINGS_SECRET` or `AUTH_SECRET`) before it is stored; never returned by the API, logged or sent to an AI model. The database is opened read-only with a statement timeout, and only a bounded sample is read.
- **What an AI model sees for company data:** column statistics, the findings, and up to six clipped example values from the affected columns only. If that is not acceptable for a customer, use a self-hosted model or keep the feature off.
- Google Trends stays the default; switching back needs the company password.

## Run locally

Python 3.11+ and Node 22. Keep your private `backend/.env` and `frontend/.env` (examples provided). Use a test database for development.

```powershell
cd backend
python -m pip install -r requirements.txt
python -m unittest discover -s ../tests -v
python -c "from dotenv import load_dotenv; load_dotenv('.env', override=True); import uvicorn; uvicorn.run('server:app', host='127.0.0.1', port=8000)"
```

```powershell
cd frontend
npm ci --legacy-peer-deps
$env:REACT_APP_BACKEND_URL="http://127.0.0.1:8000"
npm start
```

Useful settings (backend `.env`, and the Render environment):

| Variable | Purpose |
|---|---|
| `ADMIN_EMAIL`, `ADMIN_PASSWORD` | The dashboard sign-in account (required) |
| `AUTH_SECRET` | Long random string: signs sign-in tokens and encrypts a saved company connection (required) |
| `SETTINGS_PASSCODE` | Company password needed to change the database (required to use Database Settings) |
| `GROQ_API_KEY`, `GEMINI_API_KEY` | Free-tier model providers (automatic fallback between them) |
| `GROQ_MODEL` | Use `openai/gpt-oss-120b` |
| `GEMINI_MODEL` | Use `gemini-3.5-flash-lite` |
| `TICK_SECONDS` | Gap between ETL cycles (90 recommended on free tiers) |
| `FAILURE_CHANCE` | `0` for plain monitoring; above 0 enables the chaos simulations |
| `CHAOS_INTERVAL_SECONDS` | Gap between simulations (default 180, minimum 120) |
| `LLM_RETRY_SECONDS` | Wait before retrying a failed model call (default 4) |

## Evaluation and honest limits

- `python -m unittest discover -s tests -v` runs the regression suite (mocked models). `python tests/run_eval.py` runs a mock evaluation of the plumbing; mock numbers prove the code path, not model quality.
- `python tests/run_eval.py --live -n 20` measures the real models: AI-fixed rate, fallback rate, diagnosis accuracy, next-batch pass rate. Free-tier quotas make small live samples noisy; report the fallback share separately and do not quote a single run as a rate.
- Some defects destroy information and cannot be repaired by cleaning; those end as `SAFETY_FALLBACK` by design.
- Free-tier providers sometimes return 429/503 or malformed JSON. The app retries, switches provider and then falls back; it never fakes an AI action.
- `offline/optimize_agents.py` is an offline DSPy prompt optimizer (`--dry-run` first). It has not been run live and nothing it produces is deployed automatically.

## Production roadmap

- **Multiple customers:** this version has one administrator and one monitored database at a time. Per-customer accounts, isolated workspaces and per-customer settings are the next step.
- **More sources:** the connector layer is Postgres only. MySQL, warehouses and files would be added as further read-only connectors.
- **Company-data repair:** corrections for company tables are written by an AI engineer and validated with generic profile checks; custom per-customer validation rules and approval workflows would raise trust further.
- Paid model tiers remove the free-tier limits and raise the AI fix rate; the provider layer already supports swapping models by environment variable.
- Before commercial use: load and security testing, secret management, a data-processing agreement for any AI provider that sees customer values, and a longer live evaluation.
