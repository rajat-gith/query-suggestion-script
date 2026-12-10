"""
SQL query suggestion service.

POST /process-query turns a natural-language question about one table into SQL.
If GEMINI_API_KEY is set, Google Gemini is used (server-side, so the key is never
shipped to browsers); otherwise, or if the AI call fails, a deterministic
rule-based generator is used.
"""

from __future__ import annotations

import json
import logging
import os
import re
import urllib.error
import urllib.request
from typing import Dict, Literal, Optional

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, field_validator

from sql_rules import RuleBasedSQLGenerator

try:  # optional: load query-suggestion/.env when python-dotenv is installed
    from dotenv import load_dotenv

    load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))
except ImportError:
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("query-suggestion")

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-flash-latest").strip()
AI_TIMEOUT_SECONDS = float(os.getenv("AI_TIMEOUT_SECONDS", "20"))

app = FastAPI(title="SQL Query Generator API", version="2.0.0")


class TableRequest(BaseModel):
    natural_query: str = Field(..., min_length=1, max_length=2000)
    table_name: str = Field(..., min_length=1, max_length=255)
    columns: Dict[str, str] = Field(..., description="column name -> data type")
    schema_name: Optional[str] = Field(None, max_length=255)
    dialect: Literal["mysql", "postgresql"] = "mysql"

    @field_validator("natural_query")
    @classmethod
    def not_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("natural_query must not be blank")
        return v.strip()

    @field_validator("columns")
    @classmethod
    def has_columns(cls, v: Dict[str, str]) -> Dict[str, str]:
        if not v:
            raise ValueError("columns must not be empty")
        if len(v) > 1000:
            raise ValueError("too many columns")
        return v


class QueryResponse(BaseModel):
    sql_query: str
    source: Literal["ai", "rules"]
    explanation: Optional[str] = None
    message: str


def _strip_code_fence(text: str) -> str:
    match = re.search(r"```(?:sql|json)?\s*(.*?)```", text, re.S | re.I)
    return (match.group(1) if match else text).strip()


def generate_with_gemini(req: TableRequest) -> Optional[tuple[str, str]]:
    """Returns (sql, explanation) or None if the AI path is unavailable/failed."""
    if not GEMINI_API_KEY:
        return None

    dialect = "MySQL" if req.dialect == "mysql" else "PostgreSQL"
    schema = "\n".join(f"  - {name}: {typ}" for name, typ in req.columns.items())
    qualified = f"{req.schema_name}.{req.table_name}" if req.schema_name else req.table_name
    prompt = (
        f"You write {dialect} SQL. Table `{qualified}` has these columns:\n{schema}\n\n"
        f"Write ONE SQL statement that answers this request:\n\"{req.natural_query}\"\n\n"
        "Rules:\n"
        "- Use only the table and columns listed above; quote identifiers for the dialect.\n"
        "- For SELECT without an explicit limit, add LIMIT 100.\n"
        "- For UPDATE/DELETE always include a WHERE clause; if the request does not say "
        "which rows, use the placeholder <condition>.\n"
        "- If the request cannot be answered from this table, explain why in explanation and return an empty sql.\n"
        'Respond with JSON only: {"sql": "...", "explanation": "one short sentence"}'
    )
    body = json.dumps(
        {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.1, "responseMimeType": "application/json"},
        }
    ).encode()
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    request = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json", "x-goog-api-key": GEMINI_API_KEY},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=AI_TIMEOUT_SECONDS) as resp:
            payload = json.loads(resp.read().decode())
        text = payload["candidates"][0]["content"]["parts"][0]["text"]
        parsed = json.loads(_strip_code_fence(text))
        sql = (parsed.get("sql") or "").strip()
        explanation = (parsed.get("explanation") or "").strip()
        if not sql:
            raise HTTPException(status_code=400, detail=explanation or "The question can't be answered from this table.")
        if not sql.endswith(";"):
            sql += ";"
        return sql, explanation
    except HTTPException:
        raise
    except urllib.error.HTTPError as e:
        try:
            detail = json.loads(e.read().decode()).get("error", {}).get("message", "")
        except Exception:
            detail = ""
        log.warning("Gemini request failed with HTTP %s (%s); falling back to rules", e.code, detail[:200])
    except Exception as e:  # network errors, malformed responses, ...
        log.warning("Gemini request failed (%s); falling back to rules", type(e).__name__)
    return None


@app.get("/health")
def health():
    return {"status": "ok", "ai_enabled": bool(GEMINI_API_KEY), "model": GEMINI_MODEL if GEMINI_API_KEY else None}


# A sync endpoint runs in FastAPI's threadpool, so the blocking AI call
# does not stall the event loop.
@app.post("/process-query", response_model=QueryResponse)
def process_query(request: TableRequest):
    log.info("Generating %s query for table %s", request.dialect, request.table_name)

    ai_result = generate_with_gemini(request)
    if ai_result:
        sql, explanation = ai_result
        return QueryResponse(sql_query=sql, source="ai", explanation=explanation, message="Query generated with AI")

    try:
        generator = RuleBasedSQLGenerator(
            request.table_name, request.columns, request.dialect, request.schema_name
        )
        sql, explanation = generator.generate(request.natural_query)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception:
        log.exception("Rule-based generation failed")
        raise HTTPException(status_code=500, detail="Failed to generate a query")

    return QueryResponse(sql_query=sql, source="rules", explanation=explanation, message="Query generated")


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    host = os.getenv("HOST", "0.0.0.0")
    uvicorn.run("main:app", host=host, port=port, reload=os.getenv("RELOAD") == "1")
