# Local Development Setup
## Zero infrastructure — no S3, no PostgreSQL, no Docker required

---

## How It Works

| Concern | Production | Local Dev |
|---|---|---|
| Parquet storage | S3 / MinIO | Local filesystem `./dev_data/parquet/` |
| Database | PostgreSQL | SQLite file `./dev_data/app.db` |
| Auth | OIDC / Active Directory | Bypass — fixed dev user |
| DuckDB S3 extensions | `httpfs` loaded | Not loaded (not needed) |

Everything is controlled by `APP_ENV=local` in your `.env` file.

---

## 1. Local `.env` File

Create `backend/.env.local`:

```env
APP_ENV=local

# Local filesystem — DuckDB reads directly from here, no S3 needed
PARQUET_BASE_PATH=./dev_data/parquet

# SQLite — single file, no server needed
DATABASE_URL=sqlite+aiosqlite:///./dev_data/app.db

# DuckDB — reduced for local dev
DUCKDB_MAX_CONNECTIONS=2
DUCKDB_MEMORY_LIMIT_GB=4
DUCKDB_THREADS_PER_CONN=2
DUCKDB_QUERY_TIMEOUT_SECONDS=30

# Auth bypass
AUTH_BYPASS_DEV=true
AUTH_BYPASS_USER=dev_user

LOG_LEVEL=DEBUG
CORS_ORIGINS=http://localhost:5173
```

---

## 2. Config — Environment-Aware Settings

```python
# backend/app/core/config.py
from pydantic_settings import BaseSettings
from pydantic import computed_field
from pathlib import Path

class Settings(BaseSettings):
    APP_ENV: str = "local"
    PARQUET_BASE_PATH: str = "./dev_data/parquet"
    DATABASE_URL: str = "sqlite+aiosqlite:///./dev_data/app.db"
    DUCKDB_MAX_CONNECTIONS: int = 2
    DUCKDB_MEMORY_LIMIT_GB: int = 4
    DUCKDB_THREADS_PER_CONN: int = 2
    DUCKDB_QUERY_TIMEOUT_SECONDS: int = 30
    AUTH_BYPASS_DEV: bool = False
    AUTH_BYPASS_USER: str = "dev_user"
    OIDC_DISCOVERY_URL: str = ""
    OIDC_CLIENT_ID: str = ""
    OIDC_CLIENT_SECRET: str = ""
    LOG_LEVEL: str = "INFO"
    CORS_ORIGINS: str = "http://localhost:5173"

    @computed_field
    @property
    def is_local(self) -> bool:
        return self.APP_ENV == "local"

    @computed_field
    @property
    def is_sqlite(self) -> bool:
        return self.DATABASE_URL.startswith("sqlite")

    class Config:
        env_file = ".env.local"
        env_file_encoding = "utf-8"

settings = Settings()
```

---

## 3. DuckDB Pool — Local Mode

When `APP_ENV=local`, skip S3 config and extensions entirely:

```python
# backend/app/db/duckdb_pool.py  (updated _create_connection)

def _create_connection(self) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute(f"SET memory_limit='{self._per_conn_memory}'")
    conn.execute(f"SET threads={settings.DUCKDB_THREADS_PER_CONN}")

    if not settings.is_local:
        # Only load S3 extensions in non-local environments
        conn.execute("INSTALL httpfs; LOAD httpfs;")
        conn.execute(f"SET s3_endpoint='{settings.S3_ENDPOINT_URL}'")
        conn.execute(f"SET s3_access_key_id='{settings.S3_ACCESS_KEY}'")
        conn.execute(f"SET s3_secret_access_key='{settings.S3_SECRET_KEY}'")
        conn.execute("SET s3_url_style='path'")

    return conn
```

---

## 4. Parquet Catalog — Local Filesystem Mode

```python
# backend/app/db/parquet_catalog.py

import os
from pathlib import Path
from app.core.config import settings

class ParquetCatalog:

    def get_glob_path(self, run_ids: list[str], cob_date: date) -> str:
        if settings.is_local:
            return self._local_glob(run_ids, cob_date)
        return self._s3_glob(run_ids, cob_date)

    def _local_glob(self, run_ids: list[str], cob_date: date) -> str:
        """
        Returns a local filesystem glob that DuckDB can scan directly.
        Example: ./dev_data/parquet/cob_date=2024-01-15/*/*.parquet
        DuckDB hive_partitioning=true works identically on local paths.
        """
        base = Path(settings.PARQUET_BASE_PATH)
        date_str = cob_date.isoformat()
        # If specific run_ids requested, scope to them; else return all for date
        if run_ids:
            paths = []
            for run_id in run_ids:
                # Walk to find the methodology directory containing this run_id
                date_dir = base / f"cob_date={date_str}"
                for meth_dir in date_dir.iterdir():
                    run_dir = meth_dir / f"run_id={run_id}"
                    if run_dir.exists():
                        paths.append(str(run_dir / "*.parquet"))
            return paths  # DuckDB accepts list of paths
        return str(base / f"cob_date={date_str}" / "*" / "*" / "*.parquet")

    async def discover_runs(self) -> list[RunRecord]:
        if settings.is_local:
            return self._discover_local_runs()
        return await self._discover_s3_runs()

    def _discover_local_runs(self) -> list[RunRecord]:
        """Walk local parquet directory tree and register runs."""
        base = Path(settings.PARQUET_BASE_PATH)
        runs = []
        if not base.exists():
            return runs
        for cob_dir in base.glob("cob_date=*"):
            cob_date = date.fromisoformat(cob_dir.name.split("=")[1])
            for meth_dir in cob_dir.iterdir():
                methodology = meth_dir.name.split("=")[1]
                for run_dir in meth_dir.iterdir():
                    run_id = run_dir.name.split("=")[1]
                    runs.append(RunRecord(
                        run_id=run_id,
                        cob_date=cob_date,
                        methodology=methodology,
                        parquet_path=str(run_dir),
                        configuration={},
                    ))
        return runs
```

---

## 5. Database — SQLite Compatibility

SQLAlchemy 2.0 with async SQLite works identically to PostgreSQL for our schema with two small adjustments:

```python
# backend/app/postgres/database.py

from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from app.core.config import settings

engine = create_async_engine(
    settings.DATABASE_URL,
    # SQLite-specific: check_same_thread=False required for async
    connect_args={"check_same_thread": False} if settings.is_sqlite else {},
    echo=settings.is_local,
)

AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
```

Alembic also works with SQLite. Add this to `alembic/env.py`:

```python
# alembic/env.py — handle SQLite dialect differences
def run_migrations_online():
    connectable = engine_from_config(...)

    with connectable.connect() as connection:
        # SQLite doesn't support ALTER COLUMN — use batch mode
        with context.begin_transaction():
            context.configure(
                connection=connection,
                target_metadata=target_metadata,
                render_as_batch=settings.is_sqlite,  # <-- key line
            )
            context.run_migrations()
```

**SQLite caveats for local dev (not blockers):**
- `UUID` columns become `VARCHAR(36)` — fine for dev
- `INET` type (audit_log.ip_address) becomes `VARCHAR` — fine for dev
- No `gen_random_uuid()` — use SQLAlchemy `default=uuid4` on the Python side instead
- Concurrent writes are serialised — fine for single-developer local use

---

## 6. Auth Bypass Middleware

```python
# backend/app/core/auth.py

from fastapi import Request, HTTPException
from app.core.config import settings

async def get_current_user(request: Request) -> dict:
    if settings.AUTH_BYPASS_DEV and settings.is_local:
        return {
            "sub": settings.AUTH_BYPASS_USER,
            "email": f"{settings.AUTH_BYPASS_USER}@dev.local",
            "groups": ["RISK_ALL"],
            "name": "Dev User",
        }
    # ... real OIDC token validation for non-local envs
    token = request.cookies.get("session") or request.headers.get("Authorization")
    if not token:
        raise HTTPException(status_code=401, detail="Not authenticated")
    return await validate_oidc_token(token)
```

---

## 7. Fixture Generator

Run this once to populate `./dev_data/parquet/` with realistic test data:

```python
# scripts/generate_fixtures.py
"""
Generates local Parquet fixture files for development.
Run with: uv run python scripts/generate_fixtures.py

Creates:
  - 2 CoB dates
  - 3 methodologies × 1 run each per date
  - 10 desks, 30 books, 15 risk factors, 500 scenarios
  - Controlled deviations (some large, some zero, some outliers)
"""

import numpy as np
import pandas as pd
from pathlib import Path
from datetime import date
import pyarrow as pa
import pyarrow.parquet as pq

BASE_PATH = Path("./dev_data/parquet")

COB_DATES = [date(2024, 1, 15), date(2024, 1, 16)]
METHODOLOGIES = {
    "TRADITIONAL_GRID": "run_tg_001",
    "NEW_GRID":         "run_ng_001",
    "FULL_REVAL":       "run_fr_001",
}
DESKS = [f"DESK_{i:02d}" for i in range(1, 11)]
BOOKS_PER_DESK = 3
RISK_FACTORS = [f"RF_{i:03d}" for i in range(1, 16)]
N_SCENARIOS = 500
BASE_CURRENCY = "USD"

rng = np.random.default_rng(42)

def generate_pnl_vector(
    methodology: str,
    desk: str,
    book: str,
    rf: str,
    cob_date: date,
    n: int = N_SCENARIOS,
) -> np.ndarray:
    """
    Full Reval is the 'true' distribution.
    Traditional Grid has a systematic bias + some books with large deviation.
    New Grid is closer to Full Reval but not identical.
    """
    seed = hash((desk, book, rf, str(cob_date))) % (2**32)
    local_rng = np.random.default_rng(seed)

    # Base distribution — skewed normal (realistic P&L)
    base = local_rng.normal(loc=-500, scale=5000, size=n)

    # Inject fat tails on 10% of risk factors
    if hash(rf) % 10 == 0:
        tail_idx = local_rng.integers(0, n, size=5)
        base[tail_idx] *= local_rng.choice([-3, 3], size=5)

    if methodology == "FULL_REVAL":
        return base

    elif methodology == "NEW_GRID":
        # New Grid: small systematic deviation + noise
        noise = local_rng.normal(0, abs(base).mean() * 0.03, size=n)
        return base + noise

    else:  # TRADITIONAL_GRID
        # Some books have large deviation (the interesting cases)
        if hash((desk, book)) % 5 == 0:
            deviation = local_rng.normal(0, abs(base).mean() * 0.15, size=n)
        else:
            deviation = local_rng.normal(0, abs(base).mean() * 0.05, size=n)
        return base + deviation


def write_run(cob_date: date, methodology: str, run_id: str):
    records = []
    business_area_map = {d: f"AREA_{(i // 3) + 1:02d}" for i, d in enumerate(DESKS)}

    for desk in DESKS:
        for b in range(BOOKS_PER_DESK):
            book_id = f"{desk}_BOOK_{b+1}"
            for rf in RISK_FACTORS:
                pnl = generate_pnl_vector(methodology, desk, book_id, rf, cob_date)
                for idx, val in enumerate(pnl, start=1):
                    records.append({
                        "run_id":            run_id,
                        "cob_date":          cob_date.isoformat(),
                        "methodology":       methodology,
                        "business_area":     business_area_map[desk],
                        "desk":              desk,
                        "book_id":           book_id,
                        "product_group":     f"PG_{(hash(book_id) % 5) + 1:02d}",
                        "product":           f"PROD_{(hash(book_id + rf) % 10) + 1:02d}",
                        "risk_factor_group": f"RFG_{int(rf.split('_')[1]) // 5 + 1:02d}",
                        "risk_factor":       rf,
                        "scenario_index":    idx,
                        "pnl_value":         float(val),
                    })

    df = pd.DataFrame(records)
    out_dir = (
        BASE_PATH
        / f"cob_date={cob_date.isoformat()}"
        / f"methodology={methodology}"
        / f"run_id={run_id}"
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(
        table,
        out_dir / "data_0001.parquet",
        compression="snappy",
        row_group_size=100_000,
    )
    n_books = len(DESKS) * BOOKS_PER_DESK
    n_rows = len(records)
    print(f"  ✓ {methodology:20s} run_id={run_id}  "
          f"{n_books} books × {len(RISK_FACTORS)} RFs × {N_SCENARIOS} scenarios "
          f"= {n_rows:,} rows")


if __name__ == "__main__":
    print(f"Writing fixtures to {BASE_PATH.resolve()}\n")
    for cob_date in COB_DATES:
        print(f"CoB date: {cob_date}")
        for methodology, run_id in METHODOLOGIES.items():
            write_run(cob_date, methodology, run_id)
        print()

    total = (
        len(COB_DATES)
        * len(METHODOLOGIES)
        * len(DESKS) * BOOKS_PER_DESK
        * len(RISK_FACTORS)
        * N_SCENARIOS
    )
    print(f"Done. Total rows: {total:,}")
    print(f"Parquet files in: {BASE_PATH.resolve()}")
```

Run it:

```bash
uv run python scripts/generate_fixtures.py
```

Expected output:

```
Writing fixtures to /your/project/dev_data/parquet

CoB date: 2024-01-15
  ✓ TRADITIONAL_GRID    run_id=run_tg_001  30 books × 15 RFs × 500 scenarios = 225,000 rows
  ✓ NEW_GRID            run_id=run_ng_001  30 books × 15 RFs × 500 scenarios = 225,000 rows
  ✓ FULL_REVAL          run_id=run_fr_001  30 books × 15 RFs × 500 scenarios = 225,000 rows

CoB date: 2024-01-16
  ...

Done. Total rows: 1,350,000
```

---

## 8. Full Local Startup (No Docker)

```bash
# 1. Install Python deps
cd backend
uv sync

# 2. Generate fixture Parquet data
uv run python scripts/generate_fixtures.py

# 3. Run DB migrations (creates dev_data/app.db SQLite file)
uv run alembic upgrade head

# 4. Start backend (uses .env.local automatically)
uv run uvicorn app.main:app --reload --port 8000 --env-file .env.local

# 5. Start frontend (new terminal)
cd frontend
npm install
npm run dev

# App running at http://localhost:5173
# API at http://localhost:8000
# API docs at http://localhost:8000/docs  (only in APP_ENV=local)
```

Zero Docker. Zero S3. Zero PostgreSQL. Total setup time from clone to running: ~2 minutes.

---

## 9. Verify DuckDB Can Read the Fixtures

Quick sanity check before starting the app — run this in a Python REPL or script:

```python
import duckdb
from pathlib import Path

conn = duckdb.connect()
path = "./dev_data/parquet/cob_date=2024-01-15/*/*/*.parquet"

result = conn.execute(f"""
    SELECT
        methodology,
        COUNT(DISTINCT book_id)  AS books,
        COUNT(DISTINCT risk_factor) AS rfs,
        COUNT(*)                 AS total_rows,
        ROUND(AVG(pnl_value), 2) AS mean_pnl
    FROM parquet_scan('{path}', hive_partitioning=true)
    GROUP BY methodology
    ORDER BY methodology
""").df()

print(result)
```

Expected:

```
          methodology  books  rfs  total_rows  mean_pnl
0        FULL_REVAL     30   15      225000    -498.xx
1             NEW_GRID   30   15      225000    -498.xx
2   TRADITIONAL_GRID     30   15      225000    -498.xx
```

---

## 10. Add to `.cursor/rules/` (local-dev.mdc)

```markdown
---
description: Local development mode — no S3, no PostgreSQL. Applied when working on config, catalog, or pool files.
globs: backend/app/core/config.py,backend/app/db/**,scripts/**
alwaysApply: false
---

# Local Dev Mode Rules

When APP_ENV=local:
- DuckDB reads from local filesystem (./dev_data/parquet/) — no S3 extensions loaded
- Database is SQLite (./dev_data/app.db) — same ORM models, render_as_batch=True in Alembic
- Auth is bypassed — get_current_user() returns fixed dev_user dict
- API docs (/docs, /redoc) are enabled
- All S3 config env vars (S3_ENDPOINT_URL etc.) are optional and ignored

ParquetCatalog.get_glob_path() returns local filesystem paths when is_local=True.
DuckDB pool skips httpfs/s3 extension loading when is_local=True.
SQLAlchemy engine uses connect_args={"check_same_thread": False} for SQLite.
Alembic uses render_as_batch=True for SQLite to support ALTER TABLE operations.

Never hardcode APP_ENV checks outside of config.py, duckdb_pool.py, parquet_catalog.py,
auth.py, and database.py. All other code is environment-agnostic.
```