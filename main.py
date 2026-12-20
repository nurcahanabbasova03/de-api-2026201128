import duckdb
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

DB = "kitabxana_2026201128.duckdb"
con = duckdb.connect(DB)
app = FastAPI(title="Kitabxana API", version="1.0")


class BookIn(BaseModel):
    title: str = Field(min_length=1)
    category: str = Field(pattern="^[A-D]$")
    price: float = Field(gt=0, le=1000)


def rows(sql, params=None):
    res = con.cursor().execute(sql, params or [])
    cols = [d[0] for d in res.description]
    return [dict(zip(cols, r)) for r in res.fetchall()]


def run(sql, params=None):
    con.cursor().execute(sql, params or [])


@app.get("/health")
def health():
    return {"status": "ok", "books": rows("SELECT COUNT(*) AS n FROM dim_book")[0]["n"]}


@app.get("/books")
def list_books(
    category: str | None = Query(None, pattern="^[A-D]$"),
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=1, le=100),
):
    where = "WHERE category = ?" if category else ""
    args = [category] if category else []
    total = rows(f"SELECT COUNT(*) AS n FROM dim_book {where}", args)[0]["n"]
    items = rows(
        f"SELECT book_key, title, category, CAST(price AS DOUBLE) AS price "
        f"FROM dim_book {where} ORDER BY book_key LIMIT ? OFFSET ?",
        args + [per_page, (page - 1) * per_page],
    )
    return {"page": page, "per_page": per_page, "total": total, "items": items}


@app.get("/books/{book_key}")
def get_book(book_key: int):
    r = rows(
        "SELECT book_key, title, category, CAST(price AS DOUBLE) AS price "
        "FROM dim_book WHERE book_key = ?",
        [book_key],
    )
    if not r:
        raise HTTPException(status_code=404, detail="Kitab tapılmadı")
    return r[0]


@app.post("/books", status_code=201)
def create_book(b: BookIn):
    new_id = rows("SELECT COALESCE(MAX(book_key), 0) + 1 AS k FROM dim_book")[0]["k"]
    run("INSERT INTO dim_book VALUES (?, ?, ?, ?, ?)", [new_id, new_id, b.title, b.category, b.price])
    return {"book_key": new_id, **b.model_dump()}


@app.delete("/books/{book_key}")
def delete_book(book_key: int):
    if not rows("SELECT 1 AS x FROM dim_book WHERE book_key = ?", [book_key]):
        raise HTTPException(status_code=404, detail="Kitab tapılmadı")
    used = rows("SELECT COUNT(*) AS n FROM fact_borrowing WHERE book_key = ?", [book_key])[0]["n"]
    if used:
        raise HTTPException(status_code=409, detail=f"Kitab {used} götürmədə istifadə olunub, silinə bilməz")
    run("DELETE FROM dim_book WHERE book_key = ?", [book_key])
    return {"deleted": book_key}


@app.get("/reports/branch-revenue")
def branch_revenue():
    return rows(
        "SELECT b.branch_name, COUNT(*) AS events, CAST(SUM(f.revenue) AS DOUBLE) AS revenue "
        "FROM fact_borrowing f JOIN dim_branch b USING (branch_key) "
        "GROUP BY b.branch_name ORDER BY b.branch_name"
    )