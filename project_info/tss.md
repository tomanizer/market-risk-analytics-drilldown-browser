# Technical Design Document
## Market Risk P&L Vector Methodology Comparison & Validation Tool

**Version:** 0.1 — Draft  
**Status:** Draft for Engineering Review  
**Companion Documents:** Business Requirements Document v0.1, `.cursor/rules/`  
**Date:** February 2026

---

## Table of Contents

1. System Architecture Overview
2. Data Layer: Parquet Schema & Partitioning Strategy
3. Query Engine: DuckDB Architecture & Concurrency Model
4. Three-Way Comparison Query Design
5. Difference Vector Computation Strategy
6. Flag Exclusion Mechanism
7. PostgreSQL Schema
8. API Contract & Request/Response Shapes
9. Authentication & Authorisation Flow
10. Frontend Architecture & State Management
11. UI Design System & Styling Guide
12. Performance Targets & Query Optimisation
13. Error Handling Strategy
14. Testing Strategy
15. Development Tooling & Local Setup

---

## 1. System Architecture Overview

### 1.1 Component Map

```
┌─────────────────────────────────────────────────────────────────┐
│                        Browser (Desktop)                        │
│                React 18 + TypeScript + AG Grid                  │
└───────────────────────────┬─────────────────────────────────────┘
                            │ HTTPS / REST JSON
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│                    FastAPI Application Server                    │
│                     (Python 3.11, uvicorn)                      │
│                                                                 │
│  ┌─────────────┐  ┌──────────────┐  ┌───────────────────────┐  │
│  │ Auth Layer  │  │ Query Builder│  │  Statistics Service   │  │
│  │ (OIDC/AD)   │  │  (DuckDB SQL)│  │  (IQR, MAD, VaR, ES) │  │
│  └─────────────┘  └──────┬───────┘  └───────────────────────┘  │
│                          │                                      │
│  ┌───────────────────────▼───────────────────────────────────┐  │
│  │              DuckDB Connection Pool (max 8)               │  │
│  └──────────┬────────────────────────────┬───────────────────┘  │
│             │                            │                      │
└─────────────┼────────────────────────────┼──────────────────────┘
              │ S3 API (parquet_scan)       │ asyncpg
              │                            │
┌─────────────▼──────────┐   ┌────────────▼─────────────────────┐
│   On-Prem S3 / MinIO   │   │         PostgreSQL 15            │
│   Parquet Data Files   │   │  Flags, Annotations, Run Meta,   │
│   (Read-Only, Partd)   │   │  Audit Logs                      │
└────────────────────────┘   └──────────────────────────────────┘
```

### 1.2 Request Lifecycle
1. Browser sends POST with serialised `FilterContext` JSON body
2. FastAPI validates token (OIDC), extracts user identity
3. Route handler calls appropriate service function
4. Service calls `QueryBuilder.build_*()` → returns `(sql, params)`
5. `DuckDBPool.acquire()` checks out a connection via semaphore
6. Query executes against S3 Parquet files with hive partition pruning
7. Result DataFrame converted to Pydantic response model
8. Audit log entry written (async, non-blocking)
9. JSON response returned to browser
10. TanStack Query caches response keyed by FilterContext hash

### 1.3 Technology Versions 

| Component | 
|---|
| Python | 
| FastAPI | 
| DuckDB | 
| SQLAlchemy |
| Pydantic | 
| React | 
| TypeScript |
| AG Grid | 
| ECharts | 
| Zustand | 
| TanStack Query | 
| PostgreSQL | 
| Node.js | 

---

## 2. Data Layer: Parquet Schema & Partitioning Strategy

### 2.1 Partition Structure (Mandatory — Do Not Deviate)

```
s3://market-risk-parquet/runs/
  cob_date=2024-01-15/
    methodology=TRADITIONAL_GRID/
      run_id=run_abc123/
        data_0001.parquet
        data_0002.parquet
        ...
    methodology=NEW_GRID/
      run_id=run_def456/
        data_0001.parquet
    methodology=FULL_REVAL/
      run_id=run_ghi789/
        data_0001.parquet
```

**Why this structure:** DuckDB's hive partitioning reads the directory names as virtual columns, enabling partition pruning without scanning file footers. Every query must filter on `cob_date` and `methodology` in the `WHERE` clause so DuckDB can skip irrelevant partitions entirely.

### 2.2 Parquet File Schema

```
Column              Type        Notes
─────────────────────────────────────────────────────────────────
run_id              UTF8        Matches directory partition value
cob_date            DATE        Matches directory partition value
methodology         UTF8        TRADITIONAL_GRID | NEW_GRID | FULL_REVAL
business_area       UTF8        Top of org hierarchy
desk                UTF8        Mid org hierarchy
book_id             UTF8        Leaf of org hierarchy (~2,000 unique)
product_group       UTF8        Top of product hierarchy
product             UTF8        Leaf of product hierarchy
risk_factor_group   UTF8        Top of risk factor hierarchy
risk_factor         UTF8        Leaf of risk factor hierarchy
scenario_index      INT32       1–N (typically 500–1,000)
pnl_value           DOUBLE      Signed P&L in base currency
```

**Parquet file settings the upstream pipeline must use:**
- Row group size: 100,000 rows (balances scan parallelism vs overhead)
- Compression: Snappy (fast decompression, good for analytical workloads)
- Dictionary encoding on all string columns
- Statistics (min/max) enabled on `scenario_index` and `pnl_value`
- Target file size: 128MB per file

### 2.3 Parquet Catalog

`parquet_catalog.py` is responsible for S3 discovery and run registration. It runs:
- On app startup (full scan)
- On a 5-minute polling interval (incremental scan for new partitions)
- On-demand when `/api/runs` is called and cache is stale

```python
class ParquetCatalog:
    """
    Discovers runs from S3 partition structure and maintains
    a local PostgreSQL registry. Provides glob paths for query builder.
    """

    async def discover_runs(self) -> list[RunRecord]:
        """Scan S3, identify new run_id partitions, register in PostgreSQL."""

    def get_glob_path(self, run_ids: list[str], cob_date: date) -> str:
        """
        Returns a glob path scoped to the requested runs.
        Example: s3://bucket/runs/cob_date=2024-01-15/*/run_id=abc123/*.parquet
        For multiple runs on same cob_date, returns comma-separated paths.
        """

    async def get_runs_for_date(self, cob_date: date) -> list[RunRecord]:
        """Returns all registered runs for a given CoB date from PostgreSQL cache."""
```

---

## 3. Query Engine: DuckDB Architecture & Concurrency Model

### 3.1 The Concurrency Problem

DuckDB is not a client-server database. Each `duckdb.connect()` creates an in-process database. While DuckDB supports read parallelism within a single connection, multiple simultaneous connections to the same database file cause contention. Our approach:

**Decision: Multiple independent in-memory DuckDB connections, pooled via semaphore.**

Each connection in the pool:
- Is created fresh at acquisition time (`:memory:` mode)
- Has S3 credentials configured immediately after creation
- Registers the `httpfs` and `postgres_scanner` extensions
- Is closed after query completion (not returned to pool — connections are cheap)
- Is bound by a memory limit (`DUCKDB_MEMORY_LIMIT / max_connections`)

This avoids file locking issues entirely. The cost is extension loading per query (~50ms), which is acceptable.

### 3.2 Connection Pool Implementation

```python
# backend/app/db/duckdb_pool.py

import asyncio
import duckdb
from contextlib import asynccontextmanager
from app.core.config import settings

class DuckDBPool:
    def __init__(self):
        self._semaphore = asyncio.Semaphore(settings.DUCKDB_MAX_CONNECTIONS)
        self._queue_depth = 0
        self._per_conn_memory = self._calculate_per_conn_memory()

    def _calculate_per_conn_memory(self) -> str:
        total_gb = int(settings.DUCKDB_MEMORY_LIMIT_GB)
        per_conn_gb = max(1, total_gb // settings.DUCKDB_MAX_CONNECTIONS)
        return f"{per_conn_gb}GB"

    @asynccontextmanager
    async def acquire(self, timeout: int = None):
        timeout = timeout or settings.DUCKDB_QUERY_TIMEOUT_SECONDS
        self._queue_depth += 1
        try:
            async with asyncio.timeout(timeout):
                async with self._semaphore:
                    self._queue_depth -= 1
                    conn = self._create_connection()
                    try:
                        yield conn
                    finally:
                        conn.close()
        except asyncio.TimeoutError:
            self._queue_depth -= 1
            raise QueryTimeoutError(
                f"Query waited >{timeout}s for a DuckDB connection. "
                f"Pool exhausted ({settings.DUCKDB_MAX_CONNECTIONS} connections in use)."
            )

    def _create_connection(self) -> duckdb.DuckDBPyConnection:
        conn = duckdb.connect(":memory:")
        conn.execute(f"SET memory_limit='{self._per_conn_memory}'")
        conn.execute(f"SET threads={settings.DUCKDB_THREADS_PER_CONN}")
        conn.execute("INSTALL httpfs; LOAD httpfs;")
        conn.execute("INSTALL postgres_scanner; LOAD postgres_scanner;")
        conn.execute(f"SET s3_endpoint='{settings.S3_ENDPOINT_URL}'")
        conn.execute(f"SET s3_access_key_id='{settings.S3_ACCESS_KEY}'")
        conn.execute(f"SET s3_secret_access_key='{settings.S3_SECRET_KEY}'")
        conn.execute("SET s3_url_style='path'")
        return conn

    @property
    def queue_depth(self) -> int:
        return self._queue_depth

# Singleton — initialised once at app startup
pool = DuckDBPool()
```

### 3.3 Pool Configuration

| Setting | Default | Notes |
|---|---|---|
| `DUCKDB_MAX_CONNECTIONS` | 8 | Max concurrent queries. Tune based on server RAM. |
| `DUCKDB_MEMORY_LIMIT_GB` | 32 | Total RAM budget for DuckDB. Split across connections. |
| `DUCKDB_THREADS_PER_CONN` | 4 | CPU threads per query. 8-core server → 2 connections × 4 threads = full utilisation. |
| `DUCKDB_QUERY_TIMEOUT_SECONDS` | 30 | Hard timeout. Beyond this the connection is closed and an error returned. |

### 3.4 Running DuckDB Queries from FastAPI (Async Bridge)

FastAPI is async; DuckDB is synchronous. Bridge via `asyncio.get_event_loop().run_in_executor()` with a dedicated thread pool:

```python
# backend/app/db/executor.py
from concurrent.futures import ThreadPoolExecutor
import asyncio

_executor = ThreadPoolExecutor(max_workers=settings.DUCKDB_MAX_CONNECTIONS)

async def run_duckdb_query(conn, sql: str, params: list) -> pd.DataFrame:
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(
        _executor,
        lambda: conn.execute(sql, params).df()
    )
```

---

## 4. Three-Way Comparison Query Design

### 4.1 Decision: Single-Scan Conditional Aggregation

**Options considered:**

| Option | Pros | Cons |
|---|---|---|
| Three separate queries, merged in Python | Simple SQL | 3× S3 reads, Python merge on large data |
| JOIN of three subqueries | Single SQL | Complex, DuckDB may not optimise well |
| **Single scan, conditional aggregation** | **One S3 read, all in SQL** | **Slightly more complex SQL — chosen approach** |

**Implementation:** All three runs are included in a single `parquet_scan()` covering all three methodology partitions for the given `cob_date`. Aggregation is conditioned on `run_id`.

### 4.2 Summary Query Template

```sql
-- Generated by QueryBuilder.build_summary_query()
-- :param path_glob  — covers all 3 methodology partitions for this cob_date
-- :param run_id_tg  — Traditional Grid run_id
-- :param run_id_ng  — New Grid run_id
-- :param run_id_fr  — Full Reval run_id
-- :param cob_date

WITH base AS (
    SELECT
        {group_by_column},          -- e.g. desk, business_area, book_id
        run_id,
        scenario_index,
        pnl_value
    FROM parquet_scan(:path_glob, hive_partitioning=true)
    WHERE cob_date = :cob_date
      AND run_id IN (:run_id_tg, :run_id_ng, :run_id_fr)
      {additional_filter_clauses}   -- injected by _apply_filters()
      {flag_exclusion_clause}       -- injected by _apply_flag_exclusion()
),
agg AS (
    SELECT
        {group_by_column},

        -- Traditional Grid metrics
        percentile_cont(0.01)  WITHIN GROUP (ORDER BY pnl_value)
            FILTER (WHERE run_id = :run_id_tg)                      AS var99_tg,
        percentile_cont(0.025) WITHIN GROUP (ORDER BY pnl_value)
            FILTER (WHERE run_id = :run_id_tg)                      AS var975_tg,
        AVG(pnl_value)
            FILTER (WHERE run_id = :run_id_tg)                      AS mean_tg,

        -- New Grid metrics
        percentile_cont(0.01)  WITHIN GROUP (ORDER BY pnl_value)
            FILTER (WHERE run_id = :run_id_ng)                      AS var99_ng,
        percentile_cont(0.025) WITHIN GROUP (ORDER BY pnl_value)
            FILTER (WHERE run_id = :run_id_ng)                      AS var975_ng,
        AVG(pnl_value)
            FILTER (WHERE run_id = :run_id_ng)                      AS mean_ng,

        -- Full Reval metrics
        percentile_cont(0.01)  WITHIN GROUP (ORDER BY pnl_value)
            FILTER (WHERE run_id = :run_id_fr)                      AS var99_fr,
        percentile_cont(0.025) WITHIN GROUP (ORDER BY pnl_value)
            FILTER (WHERE run_id = :run_id_fr)                      AS var975_fr,
        AVG(pnl_value)
            FILTER (WHERE run_id = :run_id_fr)                      AS mean_fr

    FROM base
    GROUP BY {group_by_column}
)
SELECT
    *,
    -- Signed differences (direction matters)
    var99_ng  - var99_tg   AS delta_var99_ng_tg,
    var99_fr  - var99_tg   AS delta_var99_fr_tg,
    var99_fr  - var99_ng   AS delta_var99_fr_ng,
    var975_ng - var975_tg  AS delta_var975_ng_tg,
    var975_fr - var975_tg  AS delta_var975_fr_tg,
    mean_ng   - mean_tg    AS delta_mean_ng_tg,
    mean_fr   - mean_tg    AS delta_mean_fr_tg,

    -- Percentage deviations relative to Full Reval (denominator)
    CASE WHEN ABS(var99_fr) > 0
         THEN (var99_ng - var99_tg) / ABS(var99_fr) * 100 END      AS pct_delta_var99_ng_tg,
    CASE WHEN ABS(var99_fr) > 0
         THEN (var99_fr - var99_tg) / ABS(var99_fr) * 100 END      AS pct_delta_var99_fr_tg

FROM agg
ORDER BY ABS(delta_var99_fr_tg) DESC NULLS LAST
LIMIT 10000
```

### 4.3 Query Builder Interface

```python
# backend/app/db/query_builder.py

class QueryBuilder:

    def build_summary_query(self, ctx: FilterContext, paths: list[str]) -> tuple[str, dict]:
        """Returns (sql, named_params). group_by_column derived from ctx.group_by."""

    def build_drilldown_query(self, ctx: FilterContext, paths: list[str]) -> tuple[str, dict]:
        """Same as summary but group_by is advanced one level down the hierarchy."""

    def build_drillthrough_query(self, ctx: FilterContext, paths: list[str]) -> tuple[str, dict]:
        """group_by switches to ctx.drill_target dimension."""

    def build_vector_detail_query(self, ctx: FilterContext, paths: list[str]) -> tuple[str, dict]:
        """Returns per-scenario rows for all 3 runs. Limited to single book×rf scope."""

    def build_statistics_query(self, ctx: FilterContext, paths: list[str]) -> tuple[str, dict]:
        """Full statistical panel including IQR, MAD, Q1/Q3 of difference vector."""

    def build_trend_query(self, ctx: FilterContext, cob_dates: list[date], paths: list[str]) -> tuple[str, dict]:
        """Multi-date deviation trend. group_by = cob_date."""

    def _apply_filters(self, ctx: FilterContext) -> tuple[str, dict]:
        """Builds parameterised WHERE clauses from all non-None FilterContext fields."""

    def _apply_flag_exclusion(self, flags: list[FlagRecord]) -> tuple[str, dict]:
        """Returns (sql_fragment, params) for NOT EXISTS (VALUES ...). Caller fetches flags from flag_service and merges params into main query params."""

    def _get_group_by_column(self, group_by: str) -> str:
        """Maps group_by string to SQL column name. Validates against whitelist."""
        whitelist = {
            "business_area": "business_area",
            "desk": "desk",
            "book_id": "book_id",
            "product_group": "product_group",
            "product": "product",
            "risk_factor_group": "risk_factor_group",
            "risk_factor": "risk_factor",
        }
        if group_by not in whitelist:
            raise ValueError(f"Invalid group_by: {group_by}")
        return whitelist[group_by]

    def _get_next_drill_level(self, current: str) -> str:
        org = ["business_area", "desk", "book_id"]
        product = ["product_group", "product"]
        rf = ["risk_factor_group", "risk_factor"]
        for hierarchy in [org, product, rf]:
            if current in hierarchy:
                idx = hierarchy.index(current)
                if idx < len(hierarchy) - 1:
                    return hierarchy[idx + 1]
        raise ValueError(f"No drill-down level below: {current}")
```

**Security note:** `_get_group_by_column()` uses a whitelist, never interpolates user input directly into SQL. All values use parameterised queries (`?` or named params). SQL injection is impossible by construction.

---

## 5. Difference Vector Computation Strategy

### 5.1 The Problem

Computing per-scenario difference vectors (FR − TG for each of 1,000 scenarios × 2,000 books) is the most memory-intensive operation. At the vector-detail level this is manageable. At aggregate level we compute statistics of the difference vector, not the vector itself.

### 5.2 Decision: Compute in DuckDB SQL at All Levels

**Rejected approaches:**
- Pre-compute and cache in PostgreSQL: too much storage, staleness issues with flags
- Fetch raw vectors to Python and compute with NumPy: violates the no-load-to-memory rule at scale

**Chosen approach:** Use DuckDB window functions and self-join within the SQL query to compute difference vector statistics. The raw difference vector is only materialised for the vector-detail view, scoped to a single book × risk factor combination (max ~1,000 rows × 3 = 3,000 rows).

### 5.3 Statistics of the Difference Vector (SQL Implementation)

```sql
-- Difference vector statistics computed fully in SQL
-- Used in build_statistics_query()
WITH scenarios AS (
    SELECT
        scenario_index,
        MAX(pnl_value) FILTER (WHERE run_id = :run_id_fr) AS pnl_fr,
        MAX(pnl_value) FILTER (WHERE run_id = :run_id_tg) AS pnl_tg,
        MAX(pnl_value) FILTER (WHERE run_id = :run_id_ng) AS pnl_ng
    FROM parquet_scan(:path, hive_partitioning=true)
    WHERE cob_date = :cob_date
      AND run_id IN (:run_id_fr, :run_id_tg, :run_id_ng)
      {filter_clauses}
    GROUP BY scenario_index
),
diffs AS (
    SELECT
        scenario_index,
        pnl_fr - pnl_tg AS delta_fr_tg,
        pnl_ng - pnl_tg AS delta_ng_tg,
        pnl_fr - pnl_ng AS delta_fr_ng
    FROM scenarios
    WHERE pnl_fr IS NOT NULL AND pnl_tg IS NOT NULL AND pnl_ng IS NOT NULL
),
stats AS (
    SELECT
        -- IQR of FR-TG difference vector
        percentile_cont(0.25) WITHIN GROUP (ORDER BY delta_fr_tg) AS q1_fr_tg,
        percentile_cont(0.50) WITHIN GROUP (ORDER BY delta_fr_tg) AS median_fr_tg,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY delta_fr_tg) AS q3_fr_tg,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY delta_fr_tg)
          - percentile_cont(0.25) WITHIN GROUP (ORDER BY delta_fr_tg) AS iqr_fr_tg,

        -- MAD of FR-TG difference vector (approximated via two-pass)
        MEDIAN(ABS(delta_fr_tg - MEDIAN(delta_fr_tg) OVER ())) AS mad_fr_tg,

        -- Same for NG-TG
        percentile_cont(0.25) WITHIN GROUP (ORDER BY delta_ng_tg) AS q1_ng_tg,
        percentile_cont(0.50) WITHIN GROUP (ORDER BY delta_ng_tg) AS median_ng_tg,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY delta_ng_tg) AS q3_ng_tg,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY delta_ng_tg)
          - percentile_cont(0.25) WITHIN GROUP (ORDER BY delta_ng_tg) AS iqr_ng_tg
    FROM diffs
)
SELECT * FROM stats
```

### 5.4 Vector Detail Query (Raw Scenarios)

At vector-detail level only, raw scenario rows are returned. This is gated by requiring all of these filters to be set in the FilterContext: `book_id`, `risk_factor` (or `product`), and exactly one `cob_date`. Max 1,000 rows per run returned (sample outer scenarios if N > 1,000, always preserve the 10 most extreme scenarios at each tail).

---

## 6. Flag Exclusion Mechanism

### 6.1 The Cross-Database Join Problem

Flags live in PostgreSQL. Parquet data is queried by DuckDB. These must be joined at query time when `exclude_flagged=True`.

**Options considered:**

| Option | Pros | Cons |
|---|---|---|
| DuckDB `postgres_scanner` extension | Single query, no data transfer | Requires network path from DuckDB to PostgreSQL |
| Pass flag list as SQL parameters | Simple, no extension needed | Large IN() clause for many flags (manageable: expected <10,000 active flags) |
| **Pass flag list as DuckDB VALUES table** | **Handles large flag sets, single query** | **Slightly more setup** — **chosen approach** |

### 6.2 Implementation

At query time, `flag_service.py` fetches all active flags for the relevant `run_id` + `cob_date` combination from PostgreSQL (fast: indexed, small result set). These are passed to the query builder which creates an in-memory DuckDB `VALUES` clause. **All flag field values must be bound via DuckDB named parameters (`$name`); no string interpolation of run_id, book_id, risk_factor, or scenario_index is permitted.** This prevents SQL injection and correctly handles values that contain quotes or other special characters.

```python
# In flag_service.py
async def get_active_flags_for_query(
    run_ids: list[str],
    cob_date: date
) -> list[FlagRecord]:
    """Fetch from PostgreSQL. Results cached in-process for 60s per run+date combo."""
    ...

# In query_builder._apply_flag_exclusion() — returns (sql_fragment, params_update).
# Caller merges params_update into the main query params before execution.
def _apply_flag_exclusion(self, flags: list[FlagRecord]) -> tuple[str, dict]:
    if not flags:
        return "", {}

    # Build VALUES with one ($run, $book, $rf, $scenario) per flag; add to params.
    # NULL in risk_factor/scenario_index means "exclude all" at that granularity.
    placeholders = []
    params: dict = {}
    for i, f in enumerate(flags):
        run_k = f"flag_{i}_run"
        book_k = f"flag_{i}_book"
        rf_k = f"flag_{i}_rf"
        sc_k = f"flag_{i}_sc"
        placeholders.append(f"(${run_k}, ${book_k}, ${rf_k}, ${sc_k})")
        params[run_k] = f.run_id
        params[book_k] = f.book_id
        params[rf_k] = f.risk_factor  # None → NULL in DuckDB
        params[sc_k] = f.scenario_index  # None → NULL in DuckDB

    values_sql = ", ".join(placeholders)
    sql_fragment = f"""
        AND NOT EXISTS (
            SELECT 1 FROM (VALUES {values_sql})
                AS flags(run_id, book_id, risk_factor, scenario_index)
            WHERE flags.run_id = base.run_id
              AND flags.book_id = base.book_id
              AND (flags.risk_factor IS NULL OR flags.risk_factor = base.risk_factor)
              AND (flags.scenario_index IS NULL OR flags.scenario_index = base.scenario_index)
        )
    """
    return sql_fragment.strip(), params
```

The query builder merges the returned `params` into its main parameter dict before calling `conn.execute(sql, params)`. DuckDB binds `None` as SQL NULL. Unit tests must verify that flags whose fields contain single quotes, double quotes, or backslashes are handled safely (no syntax error, no injection); see `tests/unit/test_flag_exclusion.py`.

### 6.3 Flag Caching

Flags are cached in-process (Python dict) with a 60-second TTL per `(run_id, cob_date)` key. Cache is invalidated immediately when a new flag is created or deleted via the API. This avoids a PostgreSQL round-trip on every DuckDB query.

---

## 7. PostgreSQL Schema

PostgreSQL stores only application-generated data. Market risk source data is never written here.

```sql
-- Run metadata registry (populated by parquet_catalog.py)
CREATE TABLE runs (
    run_id              VARCHAR PRIMARY KEY,
    cob_date            DATE NOT NULL,
    methodology         VARCHAR NOT NULL CHECK (methodology IN (
                            'TRADITIONAL_GRID', 'NEW_GRID', 'FULL_REVAL')),
    configuration       JSONB NOT NULL DEFAULT '{}',
    parquet_path        VARCHAR NOT NULL,
    run_timestamp       TIMESTAMPTZ,
    discovered_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    record_count        BIGINT,
    book_count          INT
);
CREATE INDEX idx_runs_cob_date ON runs(cob_date);

-- Outlier flags and data error markers
CREATE TABLE outlier_flags (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    flagged_by          VARCHAR NOT NULL,       -- AD user id
    flagged_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    run_id              VARCHAR NOT NULL REFERENCES runs(run_id),
    cob_date            DATE NOT NULL,
    book_id             VARCHAR NOT NULL,
    risk_factor         VARCHAR,                -- NULL = entire book
    scenario_index      INT,                    -- NULL = entire position
    flag_type           VARCHAR NOT NULL CHECK (flag_type IN (
                            'DATA_ERROR', 'KNOWN_OUTLIER', 'UNDER_INVESTIGATION')),
    reason              TEXT NOT NULL,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    deactivated_by      VARCHAR,
    deactivated_at      TIMESTAMPTZ
);
CREATE INDEX idx_flags_run_date ON outlier_flags(run_id, cob_date) WHERE is_active = TRUE;

-- User annotations attached to findings
CREATE TABLE annotations (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    created_by          VARCHAR NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ,
    run_ids             VARCHAR[] NOT NULL,     -- comparison context
    cob_date            DATE NOT NULL,
    filter_context      JSONB NOT NULL,         -- snapshot of FilterContext
    body                TEXT NOT NULL,
    jira_ticket         VARCHAR,                -- Phase 2
    resolved            BOOLEAN NOT NULL DEFAULT FALSE
);

-- Audit log (every query and user action)
CREATE TABLE audit_log (
    id                  BIGSERIAL PRIMARY KEY,
    occurred_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    user_id             VARCHAR NOT NULL,
    action_type         VARCHAR NOT NULL,       -- QUERY | FLAG | UNFLAG | ANNOTATE | EXPORT
    filter_context      JSONB,
    query_duration_ms   INT,
    row_count           INT,
    query_hash          VARCHAR(64),
    ip_address          INET,
    error_message       TEXT
);
CREATE INDEX idx_audit_user ON audit_log(user_id, occurred_at DESC);
CREATE INDEX idx_audit_occurred ON audit_log(occurred_at DESC);

-- Partition audit_log by month in production (Postgres 15 declarative partitioning)
```

---

## 8. API Contract & Request/Response Shapes

### 8.1 FilterContext (Request Body — All POST Endpoints)

```typescript
// Canonical TypeScript type — Python Pydantic model mirrors this exactly
interface FilterContext {
  runIds: string[]              // 2 or 3 run IDs
  cobDate: string               // ISO date "2024-01-15"
  businessArea?: string
  desk?: string
  bookId?: string
  productGroup?: string
  product?: string
  riskFactorGroup?: string
  riskFactor?: string
  excludeFlagged: boolean       // default true
  groupBy: GroupByDimension     // "business_area" | "desk" | "book_id" | ...
  drillTarget?: string          // for drill-through only
}
```

### 8.2 Key Response Shapes

```typescript
// GET /api/runs?cob_date=2024-01-15
interface RunsResponse {
  cobDate: string
  runs: RunRecord[]
}
interface RunRecord {
  runId: string
  cobDate: string
  methodology: "TRADITIONAL_GRID" | "NEW_GRID" | "FULL_REVAL"
  configuration: Record<string, unknown>
  runTimestamp: string
  bookCount: number
  recordCount: number
}

// POST /api/comparison/summary
// POST /api/comparison/drilldown
// POST /api/comparison/drillthrough
interface ComparisonResponse {
  rows: ComparisonRow[]
  meta: {
    groupBy: string
    filterContext: FilterContext
    queryDurationMs: number
    rowCount: number
    flaggedRowCount: number
  }
}
interface ComparisonRow {
  dimension: string             // value of the group_by column
  // Per-run metrics (keys use run_id suffix for dynamic number of runs)
  metrics: Record<string, RunMetrics>
  // Difference columns
  deltas: {
    ngTg: DeltaMetrics
    frTg: DeltaMetrics
    frNg: DeltaMetrics
  }
  hasActiveFlags: boolean
}
interface RunMetrics {
  runId: string
  methodology: string
  var99: number | null
  var975: number | null
  es975: number | null
  mean: number | null
  stddev: number | null
}
interface DeltaMetrics {
  var99Abs: number | null
  var99Pct: number | null
  var975Abs: number | null
  meanAbs: number | null
}

// POST /api/comparison/statistics
interface StatisticsResponse {
  runStats: Record<string, FullRunStats>  // keyed by run_id
  differenceStats: {
    frTg: DiffVectorStats
    ngTg: DiffVectorStats
    frNg: DiffVectorStats
  }
}
interface DiffVectorStats {
  q1: number; median: number; q3: number; iqr: number; mad: number
  outlierThresholdLow: number   // median - k*IQR
  outlierThresholdHigh: number  // median + k*IQR
  outlierScenarioCount: number
}

// POST /api/comparison/vector-detail
interface VectorDetailResponse {
  scenarios: ScenarioRow[]
  stats: StatisticsResponse
  flaggedScenarios: number[]    // scenario_index values that are flagged
}
interface ScenarioRow {
  scenarioIndex: number
  pnlByRunId: Record<string, number>   // run_id → pnl_value
  deltaFrTg: number | null
  deltaNgTg: number | null
  isFlagged: boolean
}
```

### 8.3 Error Response Shape

```typescript
interface ApiError {
  error: string         // Human-readable message
  code: string          // Machine-readable: QUERY_TIMEOUT | INVALID_FILTER | ...
  detail?: unknown      // Additional context (validation errors, etc.)
  requestId: string     // For log correlation
}
```

---

## 9. Authentication & Authorisation Flow

### 9.1 OIDC Flow

```
Browser                FastAPI              AD / OIDC Provider
   │                      │                       │
   │── GET /auth/login ──►│                       │
   │                      │── redirect ──────────►│
   │◄── 302 to AD ────────│                       │
   │                                              │
   │── user authenticates ────────────────────────►│
   │◄── auth code ────────────────────────────────│
   │                      │                       │
   │── POST /auth/callback │                       │
   │   ?code=...  ────────►│                       │
   │                      │── token exchange ─────►│
   │                      │◄── access_token ───────│
   │◄── Set-Cookie: session│                       │
   │    (httpOnly, secure) │                       │
```

- Session token stored in `httpOnly`, `Secure`, `SameSite=Strict` cookie
- FastAPI middleware validates token on every request
- Token claims extracted: `sub` (user ID), `email`, `groups` (AD group membership)
- Token refreshed automatically if within 5 minutes of expiry

### 9.2 Authorisation (Phase 1)

Phase 1: All authenticated users see all data. No row-level restrictions.

Phase 2: AD group membership maps to Business Area access. A user in group `RISK_RATES` sees only `business_area = 'Rates'`. Implemented by injecting an additional filter into `_apply_filters()` based on the token's group claims.

---

## 10. Frontend Architecture & State Management

### 10.1 State Ownership Rules

| State Type | Owner | Rationale |
|---|---|---|
| FilterContext (current view filters) | URL query params via `useFilterContext` | Shareable, bookmarkable, survives refresh |
| Breadcrumb steps | `sessionStorage` + Zustand | Too large for URL; session-scoped is fine |
| Server data (query results) | TanStack Query cache | Automatic deduplication, background refresh |
| UI state (panel open, column visibility, active tab) | Zustand | Client-only, ephemeral |
| Selected runs for comparison | URL query params (`run_id=x&run_id=y`) | Must survive link sharing |

### 10.2 TanStack Query Configuration

```typescript
const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 2 * 60 * 1000,      // 2 minutes
      gcTime: 10 * 60 * 1000,        // 10 minutes
      retry: 1,
      refetchOnWindowFocus: false,   // financial data — don't auto-refresh mid-analysis
    },
  },
})
```

Query keys always include the full serialised `FilterContext` so cache hits are automatic for repeated navigation to the same view:

```typescript
const useComparisonSummary = (ctx: FilterContext) =>
  useQuery({
    queryKey: ['comparison', 'summary', ctx],
    queryFn: () => api.post('/comparison/summary', ctx),
    enabled: ctx.runIds.length >= 2 && !!ctx.cobDate,
  })
```

### 10.3 Drill Navigation Hook

```typescript
// hooks/useDrillNavigation.ts
export function useDrillNavigation() {
  const { ctx, setFilter } = useFilterContext()
  const { push } = useBreadcrumb()

  const drillDown = useCallback((rowValue: string) => {
    push({ label: rowValue, dimension: ctx.groupBy, snapshot: ctx })
    setFilter({
      [ctx.groupBy]: rowValue,
      groupBy: getNextLevel(ctx.groupBy),
    })
  }, [ctx, setFilter, push])

  const drillThrough = useCallback((rowValue: string, target: string) => {
    push({ label: `${rowValue} → ${target}`, dimension: ctx.groupBy, snapshot: ctx })
    setFilter({
      [ctx.groupBy]: rowValue,
      groupBy: target,
      drillTarget: target,
    })
  }, [ctx, setFilter, push])

  const navigateTo = useCallback((snapshot: FilterContext) => {
    setFilter(snapshot)  // URL update triggers React Router re-render
  }, [setFilter])

  return { drillDown, drillThrough, navigateTo }
}
```

---

## 11. UI Design System & Styling Guide

### 11.1 Design Philosophy

The interface is a **professional analytical workbench** used exclusively on desktop (min 1440px wide) by quantitative finance professionals. Design priorities in order:

1. **Information density** — show as much meaningful data as possible without clutter. No decorative whitespace.
2. **Scanability** — deviations and anomalies must jump out immediately. Use colour purposefully, not decoratively.
3. **Speed perception** — skeleton loaders, instant navigation feedback, no full-page loading states.
4. **Corporate credibility** — this tool informs decisions about production risk systems. It must feel authoritative and precise, not like a startup dashboard.

**Anti-patterns to avoid:**
- Large hero sections or marketing-style layouts
- Rounded cards with heavy drop shadows
- Generous padding between every element
- Animations on data (transitions on navigation are fine; animated numbers are not)
- Mobile-first breakpoints (this app is desktop-only, 1440px minimum)

### 11.2 Colour System

Inspired by Bank of America's corporate identity: deep navy authority, burgundy/crimson accent, neutral grey data surfaces.

```css
:root {
  /* Primary Brand */
  --color-primary:        #C8102E;   /* BofA Crimson — primary actions, active states */
  --color-primary-dark:   #A30D24;   /* Hover state for primary */
  --color-primary-subtle: #F9E5E8;   /* Light tint for highlights (light mode) */

  /* Neutrals — backgrounds and surfaces */
  --color-bg-app:         #0F1117;   /* Application background — near black */
  --color-bg-panel:       #171B24;   /* Panel/card background */
  --color-bg-surface:     #1E2330;   /* Table rows, inputs */
  --color-bg-surface-alt: #242938;   /* Alternating rows, hover states */
  --color-bg-elevated:    #2C3347;   /* Dropdowns, tooltips, modals */

  /* Navy (secondary brand) */
  --color-navy:           #012169;   /* BofA Navy — secondary accent, headers */
  --color-navy-mid:       #1A3A6B;
  --color-navy-subtle:    #1D2B4F;

  /* Text */
  --color-text-primary:   #E8EAF0;   /* Main body text */
  --color-text-secondary: #9BA3B5;   /* Labels, metadata, dimmed values */
  --color-text-tertiary:  #5C657A;   /* Placeholders, disabled */
  --color-text-inverse:   #FFFFFF;   /* Text on dark brand backgrounds */

  /* Borders */
  --color-border:         #2A3045;   /* Default border */
  --color-border-subtle:  #1E2433;   /* Very subtle separator */
  --color-border-strong:  #3D4460;   /* Active/focus borders */

  /* Semantic — Deviation Signal Colours */
  --color-deviation-high-pos:  #DC2626;  /* Large positive deviation (risk understatement) */
  --color-deviation-mid-pos:   #F97316;  /* Moderate positive deviation */
  --color-deviation-low:       #374151;  /* Near-zero deviation */
  --color-deviation-mid-neg:   #16A34A;  /* Moderate negative deviation */
  --color-deviation-high-neg:  #15803D;  /* Large negative deviation */

  /* Methodology Identity Colours — consistent everywhere */
  --color-tg:  #3B82F6;   /* Traditional Grid — Blue */
  --color-ng:  #F97316;   /* New Grid — Orange */
  --color-fr:  #22C55E;   /* Full Reval — Green */
  --color-diff:#A855F7;   /* Difference vector — Purple */

  /* Status */
  --color-flag-error:       #EF4444;
  --color-flag-outlier:     #F59E0B;
  --color-flag-investigate: #6366F1;
  --color-success:          #22C55E;
  --color-warning:          #F59E0B;
  --color-error:            #EF4444;
}
```

### 11.3 Typography

```css
/* Font imports — add to index.html */
/* IBM Plex Sans: corporate, readable, technical. Used throughout. */
/* IBM Plex Mono: for numbers, run IDs, financial figures. */

@import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@300;400;500;600&family=IBM+Plex+Mono:wght@300;400;500&display=swap');

:root {
  --font-sans:  'IBM Plex Sans', 'Helvetica Neue', Arial, sans-serif;
  --font-mono:  'IBM Plex Mono', 'Courier New', monospace;

  /* Scale — compact */
  --text-xs:   10px;   /* metadata, axis labels */
  --text-sm:   11px;   /* table cells, secondary labels */
  --text-base: 12px;   /* default body, most UI text */
  --text-md:   13px;   /* section labels, column headers */
  --text-lg:   14px;   /* panel titles */
  --text-xl:   16px;   /* page titles */
  --text-2xl:  20px;   /* rarely used */
}

body {
  font-family: var(--font-sans);
  font-size: var(--text-base);
  line-height: 1.4;
  color: var(--color-text-primary);
  background: var(--color-bg-app);
  -webkit-font-smoothing: antialiased;
}

/* All financial figures use monospace */
.numeric, td.numeric, .pnl-value, .var-value {
  font-family: var(--font-mono);
  font-size: var(--text-sm);
  font-variant-numeric: tabular-nums;
  letter-spacing: 0.01em;
}
```

### 11.4 Spacing & Density System

The grid is 4px base. Most elements use multiples of 4px. The guiding principle: **use the smallest spacing that maintains clarity**.

```css
:root {
  --space-1:  4px;
  --space-2:  8px;
  --space-3:  12px;
  --space-4:  16px;
  --space-5:  20px;
  --space-6:  24px;
  --space-8:  32px;
}

/* Tailwind config extensions */
/* Use: p-1=4px, p-2=8px, p-3=12px, p-4=16px, gap-2=8px etc. */

/* Default component densities */
.table-row        { height: 28px; }   /* AG Grid row height */
.table-header     { height: 32px; }
.toolbar          { height: 36px; }
.panel-header     { height: 32px; padding: 0 var(--space-3); }
.input-field      { height: 28px; padding: 0 var(--space-2); }
.button-sm        { height: 24px; padding: 0 var(--space-2); }
.button-md        { height: 28px; padding: 0 var(--space-3); }
.breadcrumb       { height: 28px; }
.sidebar          { width: 220px; }
.stats-panel      { /* always bottom of view, fixed height 160px */ }
```

### 11.5 Layout Structure

```
┌─────────────────────────────────────────────────────────────────────┐
│ TOPBAR [32px] — logo | app title | run selector | user | auth       │
├─────────────────────────────────────────────────────────────────────┤
│ TOOLBAR [36px] — breadcrumb (left) | filters/toggles (right)        │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  MAIN CONTENT AREA (fills remaining viewport height)                │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  COMPARISON TABLE (AG Grid) — takes ~60–70% of height        │   │
│  │  Scrollable vertically. Columns pinned horizontally.          │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  STATS PANEL [160px fixed] — 3-col stat comparison table     │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                     │
├─────────────────────────────────────────────────────────────────────┤
│ STATUSBAR [24px] — query time | row count | flag count | connection  │
└─────────────────────────────────────────────────────────────────────┘

Vector Detail View replaces the table area with:
┌──────────────────────────┬──────────────────────────────────────────┐
│ Chart panel (60% width)  │ Stats panel (40% width)                  │
│ — overlaid histograms    │ — full statistical comparison table      │
│ — difference vector      │ — VaR/ES lines, IQR/MAD figures          │
└──────────────────────────┴──────────────────────────────────────────┘
```

### 11.6 AG Grid Theme Configuration

```typescript
// AG Grid theme — extend alpine dark theme
const gridTheme = {
  // Override alpine dark to match our design system
  "--ag-background-color": "var(--color-bg-surface)",
  "--ag-odd-row-background-color": "var(--color-bg-surface-alt)",
  "--ag-header-background-color": "var(--color-bg-panel)",
  "--ag-border-color": "var(--color-border)",
  "--ag-row-border-color": "var(--color-border-subtle)",
  "--ag-font-family": "var(--font-sans)",
  "--ag-font-size": "11px",
  "--ag-row-height": "28px",
  "--ag-header-height": "32px",
  "--ag-cell-horizontal-padding": "8px",
  "--ag-header-column-separator-display": "block",
  "--ag-header-column-separator-color": "var(--color-border)",
  "--ag-selected-row-background-color": "rgba(200, 16, 46, 0.12)",
  "--ag-range-selection-border-color": "var(--color-primary)",
}

// Deviation cell colour function — used in cellStyle callbacks
export function deviationCellStyle(pctDeviation: number | null): CSSProperties {
  if (pctDeviation === null) return {}
  const abs = Math.abs(pctDeviation)
  const intensity = Math.min(abs / 20, 1)  // saturate at 20% deviation
  if (abs < 0.5) return { backgroundColor: 'transparent' }
  const r = pctDeviation > 0 ? Math.round(220 * intensity) : 0
  const g = pctDeviation < 0 ? Math.round(160 * intensity) : 0
  return {
    backgroundColor: `rgba(${r}, ${g}, 0, ${0.15 + intensity * 0.35})`,
    color: abs > 10 ? '#FFFFFF' : 'var(--color-text-primary)',
  }
}
```

### 11.7 Component Visual Specifications

**Breadcrumb:**
```
[All Desks]  ›  [Rates]  ›  [IR Swaps]  ›  Risk Factor  ←current
```
- Height: 28px, font-size: 11px, IBM Plex Sans 400
- Separator: `›` in `--color-text-tertiary`
- Past steps: `--color-primary` underline on hover, clickable
- Current step: `--color-text-primary`, bold 500

**Run Selector (in Topbar):**
- Compact pill for each selected run: `[FULL_REVAL — 2024-01-15 — run_abc]`
- Colour-coded left border by methodology (TG=blue, NG=orange, FR=green)
- Max 3 pills. Click to open run selection drawer.

**Outlier Badge:**
- 16×16px icon (triangle warning)
- Colour by flag type: red=DATA_ERROR, amber=KNOWN_OUTLIER, indigo=UNDER_INVESTIGATION
- Tooltip on hover shows reason + flagged by + date

**Loading State:**
- Skeleton rows in AG Grid (grey shimmer at 40% opacity)
- Elapsed time counter in status bar: `Querying… 2.4s`
- No full-page spinners. Table skeleton maintains layout.

**Query Elapsed Time Display (Status Bar):**
```
[●] Connected  |  Last query: 1.8s  |  2,000 rows  |  3 flags active  |  jsmith
```
Font: IBM Plex Mono, 10px, `--color-text-secondary`

### 11.8 Tailwind Config Extensions

```typescript
// tailwind.config.ts
export default {
  content: ['./src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: {
        primary: { DEFAULT: '#C8102E', dark: '#A30D24', subtle: '#F9E5E8' },
        navy: { DEFAULT: '#012169', mid: '#1A3A6B', subtle: '#1D2B4F' },
        surface: {
          app: '#0F1117',
          panel: '#171B24',
          DEFAULT: '#1E2330',
          alt: '#242938',
          elevated: '#2C3347',
        },
        border: { DEFAULT: '#2A3045', subtle: '#1E2433', strong: '#3D4460' },
        meth: { tg: '#3B82F6', ng: '#F97316', fr: '#22C55E', diff: '#A855F7' },
      },
      fontFamily: {
        sans: ['IBM Plex Sans', 'Helvetica Neue', 'Arial', 'sans-serif'],
        mono: ['IBM Plex Mono', 'Courier New', 'monospace'],
      },
      fontSize: {
        'xxs': '10px',
        'xs': '11px',
        'sm': '12px',
        'base': '12px',
        'md': '13px',
        'lg': '14px',
        'xl': '16px',
      },
      spacing: {
        '1': '4px', '2': '8px', '3': '12px',
        '4': '16px', '5': '20px', '6': '24px', '8': '32px',
      },
    },
  },
}
```

---

## 12. Performance Targets & Query Optimisation

### 12.1 Performance Targets

| Query Type | Target P50 | Target P95 | Hard Limit |
|---|---|---|---|
| Summary (Business Area level) | 1.5s | 4s | 10s |
| Summary (Desk level) | 2s | 5s | 15s |
| Drilldown (Book level) | 2.5s | 6s | 20s |
| Drill-through (Risk Factor) | 3s | 8s | 25s |
| Vector Detail (1 book × 1 RF) | 1s | 3s | 10s |
| Statistics Panel | 2s | 5s | 15s |
| CoB Date Trend (12 months) | 4s | 10s | 30s |

### 12.2 Query Optimisation Checklist

Every query must be verified against this checklist during development:

- [ ] Partition columns (`cob_date`, `methodology`, `run_id`) in WHERE clause before any other filter
- [ ] `hive_partitioning=true` on all `parquet_scan()` calls
- [ ] `EXPLAIN` output reviewed — confirm partition pruning is active (look for `Hive Partitioning Filter` in plan)
- [ ] No `SELECT *` — only required columns selected
- [ ] Aggregation performed in SQL, not Python
- [ ] LIMIT applied at SQL level
- [ ] For multi-date trend queries: loop over dates in SQL (VALUES clause), not Python

### 12.3 Query Result Caching (Phase 3)

Phase 1: No caching beyond TanStack Query's 2-minute client-side cache.

Phase 3: Redis cache keyed by `sha256(FilterContext JSON)`. TTL 5 minutes. Cache invalidated on new flag creation for the relevant `run_id` + `cob_date`. Estimated cache hit rate: >60% for summary views (users frequently navigate back).

---

## 13. Error Handling Strategy

### 13.1 Backend Error Hierarchy

```python
class AppError(Exception):
    status_code: int = 500
    code: str = "INTERNAL_ERROR"

class QueryTimeoutError(AppError):
    status_code = 504
    code = "QUERY_TIMEOUT"

class InvalidFilterError(AppError):
    status_code = 400
    code = "INVALID_FILTER"

class RunNotFoundError(AppError):
    status_code = 404
    code = "RUN_NOT_FOUND"

class InsufficientDataError(AppError):
    status_code = 422
    code = "INSUFFICIENT_DATA"    # e.g. only 1 run found for a 3-way comparison

class S3AccessError(AppError):
    status_code = 503
    code = "DATA_SOURCE_UNAVAILABLE"
```

Global FastAPI exception handler converts all `AppError` subclasses to the standard error JSON shape with a unique `requestId` for log correlation.

### 13.2 Frontend Error Handling

- Query errors displayed inline in the table area (not modal, not toast) — user must be able to see the error while their breadcrumb remains intact
- `QUERY_TIMEOUT`: show with a "Simplify filters or reduce date range" suggestion
- `DATA_SOURCE_UNAVAILABLE`: show prominent banner, retry button, contact info
- Network errors: TanStack Query retries once after 2s, then shows error state

---

## 14. Testing Strategy

### 14.1 Backend Tests

```
tests/
├── unit/
│   ├── test_query_builder.py       # Core: all query variations, filter combinations
│   ├── test_statistics_service.py  # All statistical measures, edge cases (empty, NaN)
│   ├── test_flag_exclusion.py      # Flag exclusion SQL generation
│   └── test_parquet_catalog.py     # S3 path resolution, glob generation
├── integration/
│   ├── conftest.py                 # DuckDB in-memory + fixture Parquet files
│   ├── test_summary_queries.py     # End-to-end query execution on fixture data
│   ├── test_drilldown.py
│   └── test_vector_detail.py
└── fixtures/
    └── generate_fixtures.py        # Script to generate test Parquet files
```

**Fixture data generator** (`generate_fixtures.py`) must produce:
- 3 runs for 2 CoB dates
- 10 desks, 50 books, 20 risk factors, 500 scenarios
- Controlled deviations: some books with large FR−TG deviation, some with none
- Known outlier scenarios for outlier detection testing
- Several active flags in the test PostgreSQL instance

### 14.2 Frontend Tests

```
src/
├── hooks/__tests__/
│   ├── useFilterContext.test.ts    # URL serialisation round-trips
│   ├── useDrillNavigation.test.ts  # Drill-down/through state transitions
│   └── useBreadcrumb.test.ts
└── components/__tests__/
    ├── ComparisonTable.test.tsx    # Context menu, cell colour, flag icons
    └── VectorChart.test.tsx        # Chart renders with 3 series + diff panel
```

---

## 15. Development Tooling & Local Setup

### 15.1 Prerequisites

```
Docker Desktop (or Docker Engine + Compose)
Node.js 20 LTS
Python 3.11
uv (pip install uv)
```

### 15.2 Local Setup

```bash
# Clone and setup
git clone <repo>
cd risk-comparison-tool

# Backend
cd backend
uv sync
cp ../.env.example .env    # fill in values

# Frontend
cd ../frontend
npm install

# Start infrastructure (MinIO + PostgreSQL)
docker compose up -d postgres minio

# Run DB migrations
cd backend
uv run alembic upgrade head

# Seed MinIO with fixture Parquet data
uv run python tests/fixtures/generate_fixtures.py

# Start backend
uv run uvicorn app.main:app --reload --port 8000

# Start frontend (new terminal)
cd frontend
npm run dev
```

### 15.3 Environment Variables (`.env.example`)

```env
# S3 / MinIO
S3_ENDPOINT_URL=http://localhost:9000
S3_BUCKET=market-risk-parquet
S3_ACCESS_KEY=minioadmin
S3_SECRET_KEY=minioadmin
PARQUET_BASE_PATH=s3://market-risk-parquet/runs/

# PostgreSQL
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/risk_validation

# DuckDB
DUCKDB_MAX_CONNECTIONS=4
DUCKDB_MEMORY_LIMIT_GB=8
DUCKDB_THREADS_PER_CONN=2
DUCKDB_QUERY_TIMEOUT_SECONDS=30

# Auth (set to bypass in dev)
OIDC_DISCOVERY_URL=
OIDC_CLIENT_ID=
OIDC_CLIENT_SECRET=
AUTH_BYPASS_DEV=true          # Development only — removes auth requirement
AUTH_BYPASS_USER=dev_user

# App
APP_ENV=development
LOG_LEVEL=DEBUG
CORS_ORIGINS=http://localhost:5173
```

### 15.4 Suggested Agent Task Sequence (Phase 1)

Follow this order strictly. Each task is independently testable before the next begins.

1. **Parquet fixtures + schema** — `generate_fixtures.py`, validate with DuckDB CLI
2. **DuckDB pool** — `duckdb_pool.py` with unit tests (mock S3)
3. **Query builder** — `query_builder.py` with comprehensive unit tests on in-memory DuckDB
4. **PostgreSQL schema + migrations** — all tables, Alembic setup
5. **ParquetCatalog** — S3 discovery, run registration, glob path resolution
6. **Runs API** — `GET /api/runs`, `GET /api/runs/{run_id}`
7. **Summary comparison API** — `POST /api/comparison/summary` end-to-end
8. **Statistics API** — `POST /api/comparison/statistics`
9. **Drill-down API** — `POST /api/comparison/drilldown`
10. **Drill-through API** — `POST /api/comparison/drillthrough`
11. **Vector detail API** — `POST /api/comparison/vector-detail`
12. **Auth middleware** — OIDC integration (or dev bypass)
13. **Frontend: design system** — Tailwind config, CSS variables, base components
14. **Frontend: run selector** — CoB date picker + run cards
15. **Frontend: URL filter context** — `useFilterContext` hook + all URL serialisation
16. **Frontend: comparison table** — AG Grid with 3-way columns + deviation colours
17. **Frontend: breadcrumb + drill navigation** — `useDrillNavigation`, `useBreadcrumb`
18. **Frontend: stats panel** — `StatsSummaryPanel` wired to statistics API
19. **Frontend: vector chart** — `VectorChart` with 3 overlaid series + diff panel
20. **Export** — CSV and Excel export endpoints + frontend buttons
```