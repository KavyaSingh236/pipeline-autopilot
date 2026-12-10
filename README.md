
<div align="center">

# Pipeline Autopilot

### Pipelines That Heal Themselves.

**An AI-powered autonomous data reliability and self-healing ETL platform.**

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![React](https://img.shields.io/badge/React-18-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![LangGraph](https://img.shields.io/badge/LangGraph-Agentic_AI-7253D6)](https://github.com/langchain-ai/langgraph)
[![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Google Cloud](https://img.shields.io/badge/Google_Cloud-BigQuery-4285F4?logo=googlecloud&logoColor=white)](https://cloud.google.com/bigquery)

### [Live Application](https://pipeline-autopilot.netlify.app)

[Overview](#overview) •
[Architecture](#system-architecture) •
[AI Agents](#multi-agent-architecture) •
[Technology Stack](#technology-stack) •
[Getting Started](#getting-started)

</div>

---

![Pipeline Autopilot Dashboard](Images/dashboard.png)

## Overview

**A data pipeline can run successfully and still deliver the wrong data.**

Modern organizations depend on data pipelines to process millions of records and support critical business decisions. However, missing records, duplicate transactions, corrupted values and unexpected schema changes can silently compromise downstream analytics, resulting in inaccurate financial reports, operational disruptions and unreliable business insights.

Traditional monitoring-first systems primarily focus on detecting anomalies and generating alerts, often leaving engineers responsible for investigating and resolving the underlying issues.

**Pipeline Autopilot** addresses this challenge by introducing an intelligent, autonomous reliability and recovery layer into the data engineering lifecycle.

Powered by specialized AI agents, the platform independently detects anomalies, investigates root causes, generates executable corrective strategies, performs controlled recovery and validates the results — without requiring manual intervention within its supported recovery workflows.

Its intelligent Bronze–Silver–Gold ETL architecture incorporates preventive quality gates, ensuring that data is evaluated before being published for downstream analytics.

The platform supports both real-world Google Trends data and company PostgreSQL databases, making it applicable beyond a controlled demonstration environment.

Pipeline Autopilot is designed to complement existing data infrastructure and advance the transition from reactive monitoring toward autonomous data engineering.

---

## The Problem

Data reliability remains a significant challenge across modern organizations.

| Data Issue | Business Impact |
|---|---|
| Missing records | Incomplete financial and operational reporting |
| Duplicate transactions | Incorrect revenue and performance metrics |
| Corrupted values | Unreliable analytical insights |
| Schema inconsistencies | Transformation failures and reporting delays |
| Silent data-quality failures | Incorrect business decisions |
| Manual troubleshooting | Increased engineering workload and recovery time |

Pipeline Autopilot addresses these challenges by combining anomaly detection, intelligent investigation, autonomous recovery and independent verification within a unified platform.

---

## Key Features

- **Autonomous Incident Management** — Independently detects, investigates and resolves supported data-quality incidents without manual approval.
- **Multi-Agent Intelligence** — Specialized AI agents collaborate through evidence-driven investigation and recovery workflows.
- **Intelligent Root-Cause Analysis** — Uses actual data, schemas, logs, profiles and SQL results to investigate anomalies.
- **Executable AI Recovery** — Generates and tests corrective SQL rather than simply recommending solutions.
- **Independent Validation** — Verifies recovery outcomes through deterministic engineering checks.
- **Intelligent ETL** — Generates, tests and executes transformation SQL across Bronze, Silver and Gold layers.
- **Preventive Quality Gates** — Reduces the risk of unreliable data propagating downstream.
- **Real-World Data Integration** — Processes public Google Trends data through Google BigQuery.
- **Bring Your Own Database** — Supports read-only company PostgreSQL integration.
- **Live Data Observability** — Provides pipeline health, execution history, lineage and analytical insights.
- **Transparent Audit Trail** — Records AI decisions, tool executions, recovery actions and validation evidence.
- **Automated Reporting** — Generates downloadable PDF reports and scheduled email summaries.

---

## System Architecture

```mermaid
flowchart TD
    A[Google Trends / BigQuery] --> C[Source Ingestion]
    B[Company PostgreSQL] --> C

    C --> D{Operating Mode}

    D -->|Demo| E[Controlled Source Anomalies]
    D -->|Business| F[Real Data Anomaly Detection]

    E --> G[Data Quality Assessment]
    F --> G

    G --> H{Anomaly Detected?}

    H -->|Yes| I[Data Detective]
    I --> J[Fix Council]
    J --> K[Autonomous Recovery]
    K --> L[Independent Validation]

    L -->|Verified| M[Accepted Data]
    L -->|Failed| N[Safety Fallback / Containment]

    H -->|No| M

    M --> O[Bronze Layer]
    O --> P[AI ETL Engineer]
    P --> Q[Silver Layer]
    Q --> R[Gold Layer]

    Q --> S[Quality Gates]
    R --> S

    S --> T[Validated Publication]
    T --> U[(Neon PostgreSQL)]

    U --> V[FastAPI Backend]
    V <-->|REST / WebSocket| W[React Dashboard]

    I --> X[Audit Evidence]
    J --> X
    K --> X
    L --> X
    X --> U

    V --> Y[PDF Reports]
    V --> Z[Email Reports]
```

---

## Multi-Agent Architecture

Pipeline Autopilot distributes responsibilities across specialized AI agents, each contributing to an autonomous investigation, recovery and transformation workflow.

| Agent | Responsibility |
|---|---|
| **Chaos Engineer** | Introduces controlled, dataset-aware source anomalies in demonstration mode. |
| **Data Detective** | Investigates anomalies using actual data evidence, diagnostic tools and iterative reasoning. |
| **Fix Council** | Generates alternative SQL corrections and evaluates candidates in an isolated environment. |
| **Recovery Engineer** | Performs additional investigation and controlled recovery when initial corrections are insufficient. |
| **AI ETL Engineer** | Generates, tests and validates transformation SQL for downstream analytical processing. |

### Independent Validation

A separate validation mechanism evaluates AI-generated corrections and transformation results.

The system does not accept a recovery simply because an AI model reports success. Corrective actions must satisfy independent data-quality and reconciliation checks.

### Autonomous Recovery Workflow

```mermaid
flowchart LR
    A[Detect] --> B[Investigate]
    B --> C[Generate Solutions]
    C --> D[Test Candidates]
    D --> E[Recover]
    E --> F[Validate]
    F --> G[Publish]
    F -->|Failed| H[Safety Fallback]
```

All supported recovery operations are performed autonomously within defined execution and safety boundaries.

---

## What Makes It Intelligent?

Pipeline Autopilot goes beyond predefined error-to-solution mappings by combining agentic AI with executable data engineering tools.

### Evidence-Driven Investigation

Agents inspect actual database schemas, execution logs, data profiles, source comparisons and SQL query results before determining a potential root cause.

### Dynamic Solution Generation

The system generates corrective SQL based on the characteristics of the affected dataset and the evidence gathered during investigation.

### Alternative Solution Evaluation

The Fix Council can generate up to three candidate corrections and test them against independent validation requirements.

### Iterative Reasoning

Agents use the results of previous actions to determine subsequent investigation and recovery steps within bounded execution loops.

### Verified Execution

AI-generated corrections and transformations are tested in an isolated environment before acceptance.

### Autonomous Safety Mechanisms

When an AI-generated recovery cannot be verified, the system can restore a validated checkpoint where available or contain the affected batch.

---

## Intelligent ETL Pipeline

```mermaid
flowchart LR
    A[Source] --> B[Bronze]
    B --> C[Silver]
    C --> D[Gold]
    D --> E[Business Analytics]

    B -.-> F[AI ETL Engineer]
    F -.-> C
    F -.-> D

    C --> G[Quality Validation]
    D --> G
    G --> H[Verified Publication]
```

| Layer | Responsibility |
|---|---|
| **Source** | Data ingestion, profiling and anomaly assessment |
| **Bronze** | Preservation of accepted incoming data and batch metadata |
| **Silver** | Intelligent cleaning, normalization and transformation |
| **Gold** | Validated analytical datasets and business-ready insights |

The ETL architecture incorporates AI-generated SQL, isolated execution, data contracts, reconciliation and independent quality checks.

Controlled fault injection occurs at the source in demonstration mode. Downstream ETL layers focus on intelligent transformation, preventive validation and reliable publication.

---

## Operating Modes

### Google Trends — Demonstration Mode

The platform uses real-world Google Trends data retrieved through Google BigQuery.

```text
bigquery-public-data.google_trends.top_terms
```

The dataset is periodically retrieved and processed through the intelligent ETL pipeline.

Controlled source-level anomalies demonstrate the platform's ability to investigate, recover and independently validate affected data.

The data is real public trend information, not a synthetic dataset or a continuous stream of individual Google searches.

### Company Database — Business Mode

Organizations can connect their own PostgreSQL databases through the application.

The platform profiles incoming data, identifies actual anomalies and performs controlled recovery and transformation on derived datasets.

| Capability | Demo Mode | Business Mode |
|---|---|---|
| Data source | Google Trends / BigQuery | Company PostgreSQL |
| Data type | Real public data | Company data |
| Fault simulation | Enabled when configured | Disabled |
| Anomaly investigation | Autonomous | Autonomous |
| Recovery | Autonomous | Autonomous |
| Source modification | No | No |
| Independent validation | Yes | Yes |

Company database connections are read-only. Original business records are not directly modified by the recovery system.

---

## Application Walkthrough

### Secure Authentication

Protected administrator access and session management.

![Login](Images/login.png)

### Dashboard

A centralized control tower displaying pipeline health, processing activity, stage status and recovery history.

![Dashboard](Images/dashboard.png)

### Explore Data

Provides visibility into processed datasets, analytical outputs and data trends.

### AI ETL

Displays intelligent transformation workflows, stage-level data previews, execution evidence and analytical insights.

![AI ETL](Images/ai-etl.png)

### Audit Log

Records detected anomalies, diagnostic evidence, AI tool calls, corrective actions and independently verified recovery outcomes.

![Audit Log](Images/audit-log.png)

### Reports

Provides downloadable PDF reports and configurable weekly email summaries.

![Reports](Images/reports.png)

### Database Settings

Enables authorized users to connect company PostgreSQL databases through protected configuration settings.

![Database Settings](Images/database.png)

---

## Real-World Business Applications

Pipeline Autopilot is designed for organizations that depend on reliable analytical data.

| Industry | Potential Application |
|---|---|
| E-commerce | Order, transaction and revenue data reliability |
| Retail | Inventory and sales analytics |
| Financial services | Analytical data reconciliation |
| Marketing | Campaign and customer-data quality |
| Logistics | Shipment and operational data consistency |
| SaaS | Product usage and customer analytics |

### Example: E-Commerce

An e-commerce company processes thousands of customer orders every day.

Duplicate transactions or missing records could distort revenue calculations and inventory reports.

Pipeline Autopilot can investigate these anomalies, evaluate corrective strategies, recover derived data and validate analytical outputs before publication.

The platform is designed to complement existing cloud and data infrastructure rather than replace services provided by Google Cloud, AWS or Microsoft Azure.

Potential business benefits include reduced troubleshooting workloads, faster recovery and improved confidence in analytical data. These benefits require validation through controlled business pilots.

---

## Technology Stack

### Artificial Intelligence & Agentic Systems

| Technology | Purpose |
|---|---|
| LangGraph | Stateful agent investigation and recovery workflows |
| Groq | LLM inference and intelligent reasoning |
| Google Gemini | Additional AI provider and provider fallback |
| DSPy | Offline prompt optimization and evaluation |
| Pydantic | Structured tool arguments and validation |

### Data Engineering & Analytics

| Technology | Purpose |
|---|---|
| DuckDB | Isolated SQL execution and reconciliation |
| Polars | High-performance data processing and profiling |
| Pandera | Schema validation and data contracts |
| dbt Core | Analytical transformations and optional quality testing |
| dbt-duckdb | DuckDB integration for analytics engineering |
| Google BigQuery | Real-world Google Trends data ingestion |
| PostgreSQL | Persistent storage and company database integration |
| Neon | Cloud-hosted PostgreSQL |
| asyncpg | Asynchronous PostgreSQL connectivity |

### Backend

| Technology | Purpose |
|---|---|
| Python 3.11 | Core application and data engineering logic |
| FastAPI | REST APIs and backend services |
| Uvicorn | ASGI application server |
| HTTPX | External API communication |
| WebSockets | Live pipeline updates |
| Structlog | Structured operational logging |
| Cryptography / Fernet | Database credential encryption |

### Frontend

| Technology | Purpose |
|---|---|
| React 18 | Interactive application interface |
| Tailwind CSS | Responsive UI styling |
| Radix UI | Interface components |
| React Router | Application navigation |
| React Flow | Pipeline lineage visualization |
| Recharts | Analytical charts |
| Lucide | Interface icons |

### Cloud, Reporting & DevOps

| Technology | Purpose |
|---|---|
| Render | Backend deployment |
| Netlify | Frontend deployment |
| Neon | Persistent cloud database |
| GitHub Actions | Automated testing and scheduled reporting |
| ReportLab | PDF report generation |
| Resend | Email delivery |

---

## Security & Reliability

Pipeline Autopilot incorporates controlled execution and data protection mechanisms:

- Read-only company database connections.
- Isolated execution of AI-generated SQL.
- Independent recovery and transformation validation.
- Role-scoped agent tools and bounded execution loops.
- Encrypted database connection credentials.
- Signed administrator sessions.
- Protected API and WebSocket access.
- Separate database configuration passcode.
- Automated checkpoint restoration and batch containment.
- Transparent execution and recovery evidence.

External AI providers may receive limited dataset statistics and clipped example values during investigation. Sensitive production data requires additional privacy and security assessment before integration.

---

## Repository Structure

```text
pipeline-autopilot/
├── backend/
│   ├── server.py
│   ├── orchestrator.py
│   ├── agent_loops.py
│   ├── role_agents.py
│   ├── toolkit.py
│   ├── pipeline_env.py
│   ├── validator.py
│   ├── etl_agent.py
│   ├── data_source.py
│   ├── custom_source.py
│   ├── custom_pipeline.py
│   ├── ai_requests.py
│   ├── dbt_runner.py
│   └── requirements.txt
├── frontend/
│   └── src/
├── analytics/
│   └── models/
├── offline/
│   └── optimize_agents.py
├── tests/
│   └── run_eval.py
├── Images/
├── .github/
│   └── workflows/
├── db_setup.sql
├── render.yaml
├── netlify.toml
└── README.md
```

---

## Getting Started

### Prerequisites

- Python 3.11
- Node.js 22
- PostgreSQL database
- Google BigQuery service-account credentials
- Groq or Google Gemini API credentials
- Git

### Clone the Repository

```bash
git clone https://github.com/KavyaSingh236/pipeline-autopilot.git
cd pipeline-autopilot
```

### Backend Setup

Copy `backend/.env.example` to `backend/.env` and configure the required environment variables.

```bash
cd backend
python -m pip install -r requirements.txt
```

Start the backend:

```bash
python -c "from dotenv import load_dotenv; load_dotenv('.env', override=True); import uvicorn; uvicorn.run('server:app', host='127.0.0.1', port=8000)"
```

### Frontend Setup

Copy `frontend/.env.example` to `frontend/.env`.

Configure the backend URL:

```env
REACT_APP_BACKEND_URL=http://127.0.0.1:8000
```

In a separate terminal:

```bash
cd frontend
npm ci --legacy-peer-deps
npm start
```

Open `http://localhost:3000` and sign in using the configured administrator credentials.

---

## Environment Configuration

| Variable | Purpose |
|---|---|
| `DATABASE_URL` | Application PostgreSQL connection |
| `GOOGLE_CREDENTIALS_JSON` | BigQuery service-account credentials |
| `GROQ_API_KEY` | Groq API credentials |
| `GROQ_MODEL` | Groq model selection |
| `GEMINI_API_KEY` | Gemini API credentials |
| `GEMINI_MODEL` | Gemini model selection |
| `ADMIN_EMAIL` | Administrator email |
| `ADMIN_PASSWORD` | Administrator password |
| `AUTH_SECRET` | Session signing secret |
| `SETTINGS_PASSCODE` | Database settings protection |
| `SETTINGS_SECRET` | Optional separate encryption secret |
| `TICK_SECONDS` | Pipeline polling interval |
| `FAILURE_CHANCE` | Demo anomaly probability |
| `CHAOS_INTERVAL_SECONDS` | Fault simulation spacing |
| `RESEND_API_KEY` | Email delivery credentials |
| `RESEND_FROM` | Email sender |
| `ALERT_EMAIL` | Email recipient |
| `WEEKLY_REPORT_TOKEN` | Scheduled reporting authorization |
| `ALLOWED_ORIGINS` | Allowed frontend origins |
| `APP_URL` | Application URL |
| `REACT_APP_BACKEND_URL` | Frontend API URL |

Never commit API keys, database credentials or private environment files.

---

## Testing & Evaluation

The project includes automated regression tests and evaluation workflows covering agent execution, SQL recovery, ETL transformations, authentication, data validation and company database integration.

### Automated Tests

```bash
python -m unittest discover -s tests -v
```

### Mock Agent Evaluation

```bash
python tests/run_eval.py
```

### Live AI Evaluation

```bash
python tests/run_eval.py --live -n 3
```

### Offline Optimization

```bash
python -m pip install -r offline/requirements.txt
python offline/optimize_agents.py --dry-run
```

### Recovery Classification

| Outcome | Description |
|---|---|
| `AGENT_FIXED` | Independently verified AI-generated recovery |
| `SAFETY_FALLBACK` | Deterministic checkpoint restoration |
| `UNVERIFIED` | Successful recovery could not be independently established |

Mock evaluation and live-model performance are measured separately. Safety fallback outcomes are not counted as successful AI-generated recoveries.

---

## Deployment

```mermaid
flowchart LR
    A[User] --> B[Netlify / React]
    B <-->|REST / WebSocket| C[Render / FastAPI]
    C --> D[(Neon PostgreSQL)]
    C --> E[Google BigQuery]
    C --> F[Company PostgreSQL]
    C --> G[Groq / Gemini]
    C --> H[Resend]
    I[GitHub Actions] --> C
```

| Service | Deployment Role |
|---|---|
| Netlify | Frontend hosting |
| Render | Backend hosting and pipeline execution |
| Neon | Persistent PostgreSQL storage |
| GitHub Actions | Continuous testing and weekly reporting |

**Live Application:**  
https://pipeline-autopilot.netlify.app

Free-tier infrastructure and external AI provider quotas may introduce cold starts, rate limits and temporary availability constraints.

---

## Future Scope

- Expanded database and cloud warehouse integrations.
- Multi-tenant business workspaces.
- Durable autonomous recovery memory.
- Customer-specific data-quality contracts.
- Predictive anomaly detection.
- Expanded live-model benchmarking.
- Enterprise security and scalability testing.
- Controlled commercial business pilots.

Pipeline Autopilot is currently a functional, cloud-deployed prototype with potential for further commercial development. Enterprise-scale performance and security require additional validation.

---

## Academic Affiliation

**University of North Texas (UNT)**

| | |
|---|---|
| Degree | Master of Science in Data Science |
| Course | DTSC 5091 — Graduate Practicum |
| Academic Term | Fall 2026 |
| Project | Pipeline Autopilot |
| Focus | Agentic AI, Autonomous Data Engineering, Intelligent ETL and Data Reliability |

---
## Author

**[Kavya Balaji Singh](https://github.com/KavyaSingh236)**

## Faculty Supervisor

**Dr. Clifford Whitworth** — University of North Texas

## Contributor

**[Ashwin Muralidharan](https://github.com/ashwinm656)** — Recommended the integration of modern backend technologies to enhance the system’s AI capabilities.

---
