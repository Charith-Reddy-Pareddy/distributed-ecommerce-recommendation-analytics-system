"""Run the queries in sql/ on the review CSV with DuckDB."""

from pathlib import Path

import duckdb


SQL_DIR = Path(__file__).with_name("sql")
QUERIES = {"reviews_by_month"}


def query_text(name: str) -> str:
    if name not in QUERIES:
        raise ValueError(f"Unknown query: {name}")
    return (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")


def run_query(name: str, reviews: Path) -> list[dict]:
    if not reviews.is_file():
        raise FileNotFoundError(f"Review file not found: {reviews}")
    con = duckdb.connect()
    try:
        cur = con.execute(query_text(name), {"reviews": str(reviews)})
        cols = [col[0] for col in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    except duckdb.Error as exc:
        raise ValueError(f"Query {name} failed: {exc}") from exc
    finally:
        con.close()
