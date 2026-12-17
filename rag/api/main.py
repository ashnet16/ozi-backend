import json
import logging
import os
import time
from typing import Optional
from urllib.parse import quote

import asyncpg
import psycopg2
from api.services.search import search_vector
from api.utils.llm_prompts import (
    classify_prompt,
    sql_generation_prompt,
    summarization_prompt,
)
from api.utils.sql_formatter import clean_llm_sql, clean_sql
from api.utils.sql_validator import validate_safe_sql
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from llm.chatgpt.connection import ChatGPTConnectionInfo
from llm.factory import LLMFactory
from pydantic import BaseModel
from redis.asyncio import Redis

logger = logging.getLogger(__name__)


class QueryRequest(BaseModel):
    query: str
    n_results: int = 1500
    min_score: float = 0.5
    fid: str
    search_mode: str


app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Both are set in startup(), before any request is served.
redis: Redis = None  # type: ignore[assignment]
pg_pool: asyncpg.Pool = None  # type: ignore[assignment]


@app.on_event("startup")
async def startup():
    global redis, pg_pool
    redis = Redis.from_url(
        os.getenv("REDIS_URL", "redis://redis:6379"), decode_responses=True
    )

    pg_pool = await asyncpg.create_pool(
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        database=os.getenv("POSTGRES_DB", "ozi"),
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        min_size=1,
        max_size=5,
    )

    await ensure_tables()


@app.on_event("shutdown")
async def shutdown():
    if redis:
        await redis.close()

    if pg_pool:
        await pg_pool.close()


connection_info = ChatGPTConnectionInfo(api_key=os.getenv("OPENAI_API_KEY"))
llm_client = LLMFactory.create(provider="chatgpt", connection_info=connection_info)

pg_conn = psycopg2.connect(
    dbname=os.getenv("POSTGRES_DB", "ozi"),
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=os.getenv("POSTGRES_PORT", "5432"),
)
pg_conn.autocommit = True
cur = pg_conn.cursor()

# Generated and client-supplied SQL runs on its own connection, as a read-only
# role that can read only the live_* views (the analytics consumer creates it).
# Opened on first use, so the API can start before that role exists.
query_conn = None


def query_cursor():
    global query_conn
    if query_conn is None or query_conn.closed:
        query_conn = psycopg2.connect(
            dbname=os.getenv("POSTGRES_DB", "ozi"),
            user=os.getenv("OZI_QUERY_USER", "ozi_query"),
            password=os.getenv("OZI_QUERY_PASSWORD", ""),
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=os.getenv("POSTGRES_PORT", "5432"),
            options="-c search_path=api -c default_transaction_read_only=on",
        )
        query_conn.autocommit = True
    return query_conn.cursor()


@app.get("/health")
def health_check():
    try:
        cur.execute("SELECT 1;")
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "details": str(e)}


async def ensure_tables():
    async with pg_pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS query_logs (
                id SERIAL PRIMARY KEY,
                fid TEXT,
                query TEXT,
                classification TEXT[],
                sql_query TEXT,
                response_time_ms INT,
                response JSONB,
                search_mode TEXT,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
        """
        )
        await conn.execute(
            "ALTER TABLE query_logs ADD COLUMN IF NOT EXISTS search_mode TEXT;"
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                fid TEXT PRIMARY KEY,
                general_quota INT DEFAULT 20,
                deep_quota INT DEFAULT 10,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
        """
        )
        await conn.execute(
            "ALTER TABLE users DROP COLUMN IF EXISTS signer_uuid, DROP COLUMN IF EXISTS network_quota;"
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS logins (
                id SERIAL PRIMARY KEY,
                fid TEXT NOT NULL,
                login_time TIMESTAMPTZ DEFAULT NOW(),
                FOREIGN KEY (fid) REFERENCES users(fid)
            );
        """
        )
    logger.info("All necessary tables ensured.")


def enforce_quota(fid, quota_type):
    if not fid:
        return False, "Missing FID"
    cur.execute(f"SELECT {quota_type}_quota FROM users WHERE fid = %s;", (fid,))
    row = cur.fetchone()
    if not row:
        return False, "User not found or not authenticated."
    if row[0] <= 0:
        return False, f"{quota_type.capitalize()} quota exceeded."
    cur.execute(
        f"UPDATE users SET {quota_type}_quota = {quota_type}_quota - 1 WHERE fid = %s;",
        (fid,),
    )
    return True, None


def log_query(
    fid, query, classification, sql_code, response, start_time, search_mode=None
):
    response_time_ms = int((time.time() - start_time) * 1000)
    cur.execute(
        "INSERT INTO query_logs (fid, query, classification, sql_query, response_time_ms, response, search_mode) VALUES (%s, %s, %s, %s, %s, %s, %s);",
        (
            fid or "anonymous",
            query,
            classification,
            sql_code,
            response_time_ms,
            json.dumps(response),
            search_mode,
        ),
    )


@app.post("/search")
async def search_router(request: QueryRequest):
    cache_key = f"query_response:{request.fid}:{request.search_mode}:{request.query}"
    cached = await redis.get(cache_key)
    if cached:
        return JSONResponse(content=json.loads(cached))

    start = time.time()
    fid = request.fid
    search_mode = request.search_mode
    if search_mode not in ("general", "deep"):
        return JSONResponse(status_code=400, content={"error": "Invalid search mode"})
    quota_type = "general" if search_mode == "general" else "deep"
    allowed, error = enforce_quota(fid, quota_type)
    if not allowed:
        return JSONResponse(status_code=403, content={"error": error})

    classification = (
        (await llm_client.ask(classify_prompt(request.query))).strip().lower()
    )
    intents = [c.strip() for c in classification.split(",")]
    response = {"query": request.query, "classification": intents}
    sql_code_for_log = None
    top_texts = []

    if "semantic" in intents:
        vector_hits = await search_vector(request)
        async for line in vector_hits.body_iterator:
            hit = json.loads(line)
            if hit.get("payload", {}).get("text"):
                top_texts.append(hit["payload"]["text"])
        summary = (
            await llm_client.summarize(request.query, top_texts[: request.n_results])
            if top_texts
            else "No relevant casts found to summarize."
        )
        response["summary"] = summary
        response["semantic_results"] = top_texts

    if "analytic" in intents:
        sql_prompt = sql_generation_prompt(
            request.query, fid=request.fid, mode=request.search_mode
        )
        sql_code = clean_sql(clean_llm_sql(await llm_client.ask(sql_prompt)))
        validate_safe_sql(sql_code)
        sql_code_for_log = sql_code
        with query_cursor() as query_cur:
            query_cur.execute(sql_code)
            short_results = query_cur.fetchall()[: request.n_results]
        flat_rows = [", ".join(map(str, row)) for row in short_results]
        summary = await llm_client.ask(summarization_prompt(request.query, flat_rows))
        sql_encoded = quote(sql_code)
        response["sql"] = sql_code
        response["sample_results"] = short_results
        response["sql_summary"] = summary.strip()
        response["full_results_link"] = f"/query?sql={sql_encoded}"

    log_query(
        fid,
        request.query,
        intents,
        sql_code_for_log,
        response,
        start,
        request.search_mode,
    )

    await redis.set(cache_key, json.dumps(response), ex=3600)
    return response


@app.post("/auth")
async def auth_user(request: Request):
    try:
        body = await request.json()
        fid = body.get("fid")

        if not fid:
            return JSONResponse(status_code=400, content={"error": "Missing fid"})
        fid = str(fid)

        async with pg_pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO users (fid) VALUES ($1) ON CONFLICT (fid) DO NOTHING;",
                    fid,
                )

                await conn.execute("INSERT INTO logins (fid) VALUES ($1);", fid)

                row = await conn.fetchrow(
                    """
                    SELECT general_quota, deep_quota
                    FROM users
                    WHERE fid = $1;
                """,
                    fid,
                )
                general_quota = row["general_quota"]
                deep_quota = row["deep_quota"]

                login_count = await conn.fetchval(
                    "SELECT COUNT(*) FROM logins WHERE fid = $1;", fid
                )

                total_query_count = await conn.fetchval(
                    "SELECT COUNT(*) FROM query_logs WHERE fid = $1;", fid
                )

                counts = dict(
                    await conn.fetch(
                        """
                    SELECT search_mode, COUNT(*) FROM query_logs
                    WHERE fid = $1
                    GROUP BY search_mode;
                """,
                        fid,
                    )
                )
                general_count = counts.get("general", 0)
                deep_count = counts.get("deep", 0)

        return {
            "fid": fid,
            "general_quota": general_quota,
            "deep_quota": deep_quota,
            "login_attempts": login_count,
            "search_attempts_total": total_query_count,
            "search_attempts_general": general_count,
            "search_attempts_deep": deep_count,
            "general_quota_exceeded": general_quota <= general_count,
            "deep_quota_exceeded": deep_quota <= deep_count,
            "general_quota_remaining": general_quota - general_count,
            "deep_quota_remaining": deep_quota - deep_count,
            "status": "authenticated",
        }

    except Exception as e:
        logger.exception(f"/auth error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.get("/query")
async def query_full(sql: str, fid: Optional[str] = None):
    start = time.time()
    allowed, error = enforce_quota(fid, "general")
    if not allowed:
        return JSONResponse(status_code=403, content={"error": error})
    sql_code = clean_sql(clean_llm_sql(sql.strip()))
    validate_safe_sql(sql_code)
    with query_cursor() as query_cur:
        query_cur.execute(sql_code)
        rows = query_cur.fetchall()
        columns = [desc[0] for desc in query_cur.description]
    results = [dict(zip(columns, row)) for row in rows]
    log_query(
        fid,
        sql_code,
        [],
        sql_code,
        json.loads(json.dumps({"results": results}, default=str)),
        start,
    )
    return {"results": results}


@app.get("/queries")
def list_queries(limit: int = 100):
    cur.execute(
        "SELECT id, query, classification, sql_query, created_at FROM query_logs ORDER BY created_at DESC LIMIT %s;",
        (limit,),
    )
    rows = cur.fetchall()
    columns = [desc[0] for desc in cur.description]
    return {"recent_queries": [dict(zip(columns, row)) for row in rows]}
