# Sentinel Command Backend API

## Overview
A robust FastAPI-based backend service for the Sentinel Command security monitoring system. This API provides comprehensive incident management, agent tracking, and real-time metrics for security operations. Built with Python and SQLAlchemy, it offers scalable database management and efficient API endpoints for frontend integration.

## Key Features
- RESTful API built with FastAPI framework
- Incident management and tracking system
- Agent registration and monitoring
- Real-time statistics and metrics endpoints
- SQLAlchemy ORM for database operations
- CORS middleware for cross-origin requests
- Database session management and connection pooling
- Comprehensive error handling and validation
- Modular API structure with organized routes

## Technology Stack
- Runtime: Python 3.14
- Web framework: FastAPI 0.165 on Starlette 1.10, served by Uvicorn 0.54 (WebSockets enabled)
- Data: SQLAlchemy 2.1 ORM, Alembic 1.20 migrations, PostgreSQL via psycopg 3 (SQLite for tests)
- Validation and settings: Pydantic 2.14, pydantic-settings 2.16
- Auth: Clerk JWTs verified with PyJWT against the Clerk JWKS endpoint; API key for admin routes
- AI triage: Groq (Llama 3.3 70B) with a keyword fallback
- Rate limiting: slowapi; logging: loguru
- Quality: pytest 9 (warnings treated as errors), ruff, pip-audit in CI
- API docs: Swagger/OpenAPI (auto-generated)

## Getting Started
1. Create a Python 3.14 virtualenv: `python3.14 -m venv .venv && source .venv/bin/activate`
2. Install dependencies: `pip install -r requirements-dev.txt`
3. Copy `.env.example` to `.env` and set `DATABASE_URL` (PostgreSQL or `sqlite:///dev.db`)
4. Apply migrations: `alembic upgrade head` (tables and seed data are also created on startup)
5. Run the server: `uvicorn app.main:app --reload`
6. Open the API docs at http://localhost:8000/docs
7. Lint and test: `ruff check app tests migrations api && pytest`

## Deployment
- Vercel: serverless Python 3.14 function (`index.py` exposing the FastAPI `app`; `vercel.json` only trims the bundle); the simulation advances on each request instead of in a background loop.
- Render: long-running Uvicorn service (`render.yaml`) with the background simulation loop and live WebSocket updates at `/ws/updates`.

The Python version for both is read from `.python-version`.
