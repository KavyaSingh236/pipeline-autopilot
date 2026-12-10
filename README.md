
<div align="center">

# Pipeline Autopilot

### Pipelines that heal themselves.

Autonomous ETL monitoring, evidence-driven AI recovery, and validated data engineering.

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React](https://img.shields.io/badge/React-18-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![LangGraph](https://img.shields.io/badge/LangGraph-Agent%20Workflows-7253D6)](https://github.com/langchain-ai/langgraph)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Neon-4169E1?logo=postgresql&logoColor=white)](https://neon.tech/)

**[Live application](https://pipeline-autopilot.netlify.app)** · [Architecture](#system-architecture) · [Technology stack](#technology-stack) · [Local setup](#getting-started)

</div>

![Pipeline Autopilot control tower](Images/dashboard.png)

## Overview

Pipeline Autopilot is an autonomous data-reliability platform that investigates data-quality incidents, generates executable SQL corrections, verifies recovery independently, and publishes trustworthy analytical data through a Bronze–Silver–Gold pipeline.

Built as a graduate data science practicum at the University of North Texas, it combines multi-agent AI with deterministic engineering tools. Rather than asking an LLM to merely describe a fix, the system executes candidate corrections in an isolated environment and checks the results before accepting them.

### Why it matters

A malformed upstream export, duplicate record or silent schema change can contaminate downstream analytics without crashing an ETL job. Manual investigation delays reporting and consumes engineering time. Pipeline Autopilot explores how autonomous investigation and verified recovery can reduce that operational burden while preserving accountability.

## Key capabilities

| Capability | Implementation |
| --- | --- |
| Autonomous incident investigation | Iterative, tool-using Detective agent with evidence-backed diagnosis |
| AI-generated fault simulation | Dataset-aware DuckDB SQL defects, with hidden computed ground truth |
| Fix council | Up to three candidate SQL corrections tested on isolated copies |
| Self-healing recovery | Bounded recovery rounds, validated SQL patches and checkpoint containment |
| AI-driven ETL | Agent-generated Silver and Gold SQL, sandbox testing and verified publication |
| Bring your own database | Read-only PostgreSQL connector, table selection and profile-based anomaly detection |
| Data observability | Live dashboard, lineage, stage previews, execution traces and audit history |
| Reporting | On-demand PDF reports and configurable weekly email summaries |
| Access controls | Administrator sign-in, signed sessions and separate database-settings passcode |

## System architecture

```mermaid
flowchart TD
    UI[React control tower / Netlify] <-->|REST and WebSocket| API[FastAPI / Render]
    API --> O[Pipeline orchestrator]
    BQ[Google Trends / BigQuery] --> O
    PG[Company PostgreSQL / read-only] --> O
    O --> D{Source mode}
    D -->|Demo| C[Isolated Chaos simulation and agent recovery]
    D -->|Company| P[Profile comparison and anomaly detection]
    P --> R[AI SQL correction and validation]
    C --> V[Validated input or checkpoint]
    R --> V
    V --> B[Bronze: accepted input]
    B --> E[AI ETL engineer / SQL sandbox]
    E --> S[Silver: cleaned data]
    S --> G[Gold: analytical models]
    G --> Q[Independent reconciliation]
    Q --> DB[(Neon PostgreSQL)]
    O --> A[Audit evidence and run history]
    A --> DB
    DB --> API
    O -.-> L[Groq / Gemini]
    API --> PDF[ReportLab PDF]
    API --> MAIL[Resend email]
    GH[GitHub Actions] -->|Weekly report trigger| API
```

### Two operating modes

| | Google Trends demonstration | Company database monitoring |
| --- | --- | --- |
| Source | BigQuery public Google Trends dataset | User-selected PostgreSQL table |
| Fault origin | Controlled simulated defects in incoming data | Observed profile and data-quality anomalies |
| Chaos agent | Configurable | Disabled |
| Recovery | Source reconciliation, candidate SQL and next-batch dry run | AI-generated correction checked against baseline/profile constraints |
| Failed recovery | Restore validated checkpoint where possible | Hold back invalid batch and retain last good data |
| Source writes | None | None; corrections apply to derived data, not the company's source |

The default feed queries `bigquery-public-data.google_trends.top_terms`, sampling recent refreshes, selected US regions and top-ranked terms with a bounded 250-row query. It is periodically polled public data, not a live Google search event stream. Company mode reads a bounded sample (up to 2,000 rows) from one selected table.

## Multi-agent intelligence

| Role | Responsibility |
| --- | --- |
| Chaos Engineer | Profiles the incoming demo dataset and generates a realistic executable SQL defect; records hidden ground truth. |
| Data Detective | Uses LangGraph decision/action loops to inspect schemas, logs, profiles and source differences before submitting a diagnosis. |
| Fix Council | Proposes alternative cleaning SQL, tests candidates against the validator and a fresh-run dry run, then applies the first passing candidate. |
| Recovery Engineer | Uses failed attempts and diagnostic evidence to select further repair tools in bounded rounds. |
| AI ETL Engineer | Generates and verifies transformation SQL, caches validated plans and produces query-grounded analytical insights. |

The council is a candidate-generation step, not a separate independent model ensemble. The Detective and Recovery loops use LangGraph when installed; the implementation records when a plain-loop fallback is used.

```mermaid
flowchart TD
    A[Clean source snapshot] --> B[Chaos generates source defect SQL]
    B --> C[Execute defect in isolated environment]
    C --> D[Independent quality checks]
    D --> E[Detective: decide, act, observe]
    E --> F[Evidence-backed diagnosis]
    F --> G[Fix council: candidate SQL]
    G --> H{Sandbox checks and fresh-run pass?}
    H -->|Yes| I[Apply candidate]
    H -->|No| J[Recovery agent: bounded tool loop]
    J --> I
    I --> K{Final validation and root-cause dry run}
    K -->|Pass| L[AGENT_FIXED]
    K -->|Fail| M[Restore checkpoint]
    M --> N{Checkpoint validates?}
    N -->|Yes| O[SAFETY_FALLBACK]
    N -->|No| P[UNVERIFIED]
    L --> Q[Audit trace]
    O --> Q
    P --> Q
```

### Real engineering tools

The agent toolkit exposes role-scoped operations, including `get_run_state`, `get_stage_logs`, `get_schema`, `run_sql`, `profile_batch`, `compare_to_source`, `pandera_check`, `run_dbt_test`, `rerun_stage`, `duckdb_patch` and targeted record edits. Pydantic validates tool arguments; SQL restrictions and independent checks constrain execution. The standard Detective and Recovery agent loops default to six tool calls per invocation, with separate council and recovery-round budgets.

Validated corrections are retained as in-process examples for future incidents. This is bounded runtime memory, not permanent model training.

## AI ETL and data quality

```mermaid
flowchart LR
    A[Source] --> B[Bronze]
    B --> C[Silver]
    C --> D[Gold]
    B -.-> E[AI SQL sandbox]
    E -.-> C
    E -.-> D
    C --> V[Contracts and reconciliation]
    D --> V
    V --> P[Verified publication]
```

- **Bronze:** accepted source records and batch metadata.
- **Silver:** normalized terms, regions and typed fields; validated transformations.
- **Gold:** trending terms, regional leaders and analytical aggregates in the Google Trends mode.
- **Quality gates:** DuckDB reconciliation, Pandera contracts, independent reference transformations, PostgreSQL publication checks and dbt tests where available.
- **AI analytics:** generated queries provide evidence for plain-English insights; unsupported numerical claims are filtered.
- **Resilience:** validated SQL is cached and rechecked; deterministic transformations are available when AI-generated plans fail.

### Recovery is measured, not assumed

| Outcome | Meaning |
| --- | --- |
| `AGENT_FIXED` | AI-selected correction passes independent checks and a fresh-run dry run in the demo recovery workflow. |
| `SAFETY_FALLBACK` | A deterministic checkpoint restoration protects data; not counted as an AI fix. |
| `UNVERIFIED` | Recovery could not be independently established. |

The audit trail also includes tool calls, model usage, validation evidence and revealed simulation ground truth. Historical audit labels may differ from these current evaluation labels.

## Product walkthrough

### Secure sign-in
![Sign-in](Images/login.png)

### Live pipeline control tower
![Dashboard](Images/dashboard.png)

### AI ETL execution and stage evidence
![AI ETL](Images/ai-etl.png)

### Incident audit trail
![Audit log](Images/audit-log.png)

### Instant and scheduled reporting
![Reports](Images/reports.png)

### Connect a company database
![Database settings](Images/database.png)

## Technology stack

| Layer | Technologies | Role |
| --- | --- | --- |
| Frontend | React 18, Tailwind CSS, Radix UI, Lucide, React Router | Dashboard, forms and navigation |
| Visualization | React Flow, Recharts | Lineage and analytical UI components |
| Backend | Python 3.11, FastAPI, Uvicorn, Pydantic, HTTPX | APIs, orchestration, typed requests and provider calls |
| Agent orchestration | LangGraph | Bounded stateful tool-use workflows |
| Model providers | Groq, Google Gemini | Diagnosis, candidate corrections and analytical SQL generation |
| SQL engine | DuckDB | Isolated execution, reconciliation and analytical queries |
| Data processing | Polars | Batch profiling and transformations |
| Data contracts | Pandera | Schema and data-quality validation |
| Analytics engineering | dbt Core, dbt-duckdb | SQL models and optional executable quality gate |
| AI evaluation | DSPy | Offline prompt optimization; not automatically deployed |
| Source and storage | Google BigQuery, PostgreSQL, Neon, asyncpg | Public data extraction, company connector and persistent layers |
| Security | HMAC-SHA256 signed tokens, cryptography/Fernet | Session verification and encrypted saved connections |
| Live observability | WebSockets, Structlog | Live updates and structured backend logging |
| Reporting | ReportLab, Resend | PDF generation and email delivery |
| Cloud and CI | Render, Netlify, GitHub Actions | Hosting, regression checks and weekly report scheduling |

## Security and data boundaries

- Single administrator account configured through environment variables; signed sessions expire after 12 hours.
- Protected API and WebSocket access, rate-limited sign-in and database-setting attempts.
- Separate company passcode for database configuration changes.
- Saved connection strings encrypted using Fernet; credentials are not returned to the UI or sent to LLMs.
- Company connections use read-only transactions, statement timeouts and bounded sampling. Use a least-privilege database account as an additional safeguard.
- External models may receive column statistics and limited clipped example values from affected columns. Do not connect sensitive production data without reviewing provider terms, network controls and privacy requirements.
- Chaos simulations never run against company data.

## Repository structure

```text
pipeline-autopilot/
├── backend/
│   ├── server.py              # FastAPI, authentication and endpoints
│   ├── orchestrator.py        # Scheduled pipeline and incident lifecycle
│   ├── agent_loops.py         # LangGraph loops and chaos proposal
│   ├── role_agents.py         # Detective, fix council and recovery
│   ├── toolkit.py             # Role-scoped executable tools
│   ├── pipeline_env.py        # Isolated fault/recovery environment
│   ├── validator.py           # Independent quality gates
│   ├── etl_agent.py           # AI-generated ETL SQL and verification
│   ├── data_source.py         # BigQuery ingestion and publication
│   ├── custom_source.py       # Read-only PostgreSQL connector
│   ├── custom_pipeline.py     # Company profiling, repair and ETL
│   ├── ai_requests.py         # Provider fallback and retry logic
│   └── dbt_runner.py          # Executable dbt gate
├── frontend/src/              # React pages, components and API client
├── analytics/models/          # dbt Silver and Gold models
├── offline/                   # DSPy optimization and analytics tooling
├── tests/                     # Regression tests and evaluation harness
├── Images/                    # Product screenshots
├── .github/workflows/         # CI and scheduled reporting
├── db_setup.sql
├── render.yaml
└── netlify.toml
```

## Getting started

**Prerequisites:** Python 3.11, Node.js 22, a PostgreSQL test database, BigQuery service-account credentials and at least one configured LLM provider for live AI execution.

Copy `backend/.env.example` to `backend/.env` and `frontend/.env.example` to `frontend/.env`. Fill in your own credentials. Never commit private environment files.

### Backend

```bash
cd backend
python -m pip install -r requirements.txt
python -m unittest discover -s ../tests -v
python -c "from dotenv import load_dotenv; load_dotenv('.env', override=True); import uvicorn; uvicorn.run('server:app', host='127.0.0.1', port=8000)"
```

### Frontend (separate terminal)

Set `REACT_APP_BACKEND_URL=http://127.0.0.1:8000` in `frontend/.env`, then run:

```bash
cd frontend
npm ci --legacy-peer-deps
npm start
```

Open `http://localhost:3000` and sign in with the configured administrator credentials.

### Configuration

| Variable | Purpose |
| --- | --- |
| `DATABASE_URL` | Application PostgreSQL database |
| `GOOGLE_CREDENTIALS_JSON` | BigQuery service account JSON |
| `ADMIN_EMAIL`, `ADMIN_PASSWORD`, `AUTH_SECRET` | Administrator sign-in and token signing |
| `SETTINGS_PASSCODE`, `SETTINGS_SECRET` | Database settings lock and optional separate encryption secret |
| `GROQ_API_KEY`, `GROQ_MODEL` | Groq provider and model selection |
| `GEMINI_API_KEY`, `GEMINI_MODEL` | Gemini provider and model selection |
| `TICK_SECONDS` | Polling interval; deployment configuration uses 90 seconds |
| `FAILURE_CHANCE`, `CHAOS_INTERVAL_SECONDS` | Simulation probability and spacing; zero probability disables scheduled simulation |
| `RESEND_API_KEY`, `RESEND_FROM`, `ALERT_EMAIL` | Email configuration |
| `WEEKLY_REPORT_TOKEN` | Protects scheduled report trigger |
| `ALLOWED_ORIGINS`, `APP_URL` | Frontend origin and application URL |
| `REACT_APP_BACKEND_URL` | Frontend API base URL |

## Testing and evaluation

From the repository root, after installing backend dependencies:

```bash
python -m unittest discover -s tests -v
python tests/run_eval.py
python tests/run_eval.py --live -n 3
```

The regression suite covers authentication, agent loops, provider failures, fix council, ETL, validation, lineage, custom pipelines and recovery evidence. GitHub Actions runs the backend suite on pushes and pull requests.

The mock harness uses scripted model responses to test execution paths without consuming API credits. Live evaluation uses configured Groq/Gemini providers on sample scenarios and reports outcomes separately. Mock success is not a measure of real model accuracy.

Useful evaluation metrics include diagnosis accuracy, verified AI recovery rate, safety fallback rate, next-batch pass rate, recovery latency and LLM consumption. No unverified benchmark percentages are claimed here.

### Offline optimization

```bash
python -m pip install -r offline/requirements.txt
python offline/optimize_agents.py --dry-run
```

DSPy is an offline optimization path. Live optimization and promotion of improved guidance require separate evaluation; nothing is automatically promoted. dbt execution is optional and its availability is recorded by the validator.

## Deployment

| Service | Configuration |
| --- | --- |
| Render | `render.yaml`: Python backend, Uvicorn, `/api/health` health check |
| Netlify | `netlify.toml`: React build and static hosting |
| Neon | PostgreSQL application database configured through `DATABASE_URL` |
| GitHub Actions | Backend regression workflow and Monday 14:15 UTC weekly-report trigger |

Configure `BACKEND_URL` and `WEEKLY_REPORT_TOKEN` as GitHub repository secrets for scheduled reports. The matching backend report token and Resend settings must also be configured. Free-tier hosting and model quotas can introduce cold starts, rate limits and provider outages.

## Production roadmap

Pipeline Autopilot is a functional graduate-project prototype, not a certified enterprise service. Next steps include multi-tenant workspaces, additional connectors, customer-specific data contracts, stronger network isolation and secret management, approval workflows for sensitive operations, durable orchestration and recovery memory, load/security testing, and longer live-model evaluations.

## Author

**[Kavya Balaji Singh](https://github.com/KavyaSingh236)**

## Faculty Supervisor

**Dr. Clifford Whitworth** — University of North Texas

## Contributor

**[Ashwin Muralidharan](https://github.com/ashwinm656)** — Recommended the integration of modern backend technologies to enhance the system’s AI capabilities.

---
