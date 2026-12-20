\# Kitabxana API (ID 2026201128)



FastAPI + DuckDB. Data: Həftə 3-ün `kitabxana\_2026201128.duckdb` bazası (300 kitab, 25 000 götürmə).



\## İşə salma



```

pip install -r requirements.txt

```



`kitabxana\_2026201128.duckdb` faylını bu qovluğa qoy (Həftə 3 skriptləri ilə yaranır), sonra:



```

python -m uvicorn main:app --port 8000

```



Swagger: http://127.0.0.1:8000/docs



\## Endpoint-lər



\- GET /health

\- GET /books?category=A\&page=1\&per\_page=20

\- GET /books/{book\_key}

\- POST /books (title, category A-D, price > 0)

\- DELETE /books/{book\_key} (götürmədə istifadə olunubsa 409)

\- GET /reports/branch-revenue

