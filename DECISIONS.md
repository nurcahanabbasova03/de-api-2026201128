\# Project Decisions



\## 1. Framework

FastAPI was selected to build the REST API and provide automatic Swagger documentation.



\## 2. Database

DuckDB was used to reuse the database created in Week 3.



\## 3. API Design

Separate endpoints were created for health checks, book management, and branch revenue reports.



\## 4. Validation

Input validation is used when creating books. Invalid data is rejected.



\## 5. Error Handling

The API returns appropriate HTTP status codes:

\- 404 – Book not found.

\- 409 – Book cannot be deleted because it is used in borrowing records.

\- 422 – Invalid request data.

