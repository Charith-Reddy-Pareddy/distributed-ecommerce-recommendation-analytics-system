"""Run the queries in sql/ on the review CSV and product JSON with DuckDB."""

from pathlib import Path

import duckdb


SQL_DIR = Path(__file__).with_name("sql")
QUERIES = {
    "reviews_by_month",
    "ratings_by_category",
    "reviews_per_product",
    "top_products",
}


def query_text(name: str) -> str:
    if name not in QUERIES:
        raise ValueError(f"Unknown query: {name}")
    return (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")


def run_query(name: str, reviews: Path, products: Path | None = None) -> list[dict]:
    sql = query_text(name)
    files = {"reviews": reviews, "products": products}
    # DuckDB rejects parameters a query does not use, so pass only the used ones.
    params = {key: path for key, path in files.items() if f"${key}" in sql}
    for path in params.values():
        if path is None or not path.is_file():
            raise FileNotFoundError(f"Data file not found: {path}")
    con = duckdb.connect()
    try:
        cur = con.execute(sql, {key: str(path) for key, path in params.items()})
        cols = [col[0] for col in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    except duckdb.Error as exc:
        raise ValueError(f"Query {name} failed: {exc}") from exc
    finally:
        con.close()
