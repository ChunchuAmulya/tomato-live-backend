# Tomato Live: Order Dispatch & Live Tracking Backend

Backend service for real-time food order dispatch, rider location tracking, payment webhooks, and AI support.

## Architecture
- **API & Realtime Gateway:** FastAPI (Python) with Server-Sent Events (SSE) at `/api/orders/{id}/track` and OpenAPI docs at `/docs`.
- **Database:** PostgreSQL (`asyncpg`) with row-level locking (`SELECT ... FOR UPDATE`) to prevent double-assignments and enforce rider capacity.
- **Location & Queue:** Redis GEO (`GEOADD`/`GEOSEARCH`) with 60s TTL offline detection and background queue worker (`BLPOP`) with 30s offer expiration.

## Setup & Run
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000

## Required Environment Variables
- `DATABASE_URL` - PostgreSQL connection string
- `REDIS_URL` - Redis connection string
- `WEBHOOK_SECRET` - `whsec_aiopen_r2_test`
- `ENABLE_EVAL_HOOKS` - `true`
- `AI_API_KEY` - Groq/LLM API key for `/api/support/ask`

## Key Endpoints
- `POST /api/orders` (supports `Idempotency-Key`)
- `POST /api/orders/{id}/status`
- `GET /api/orders/{id}`
- `GET /api/orders/{id}/track` (SSE live stream)
- `POST /api/riders/{id}/location`
- `GET /api/riders/{id}/offers`
- `POST /api/riders/{id}/offers/{offerId}/accept`
- `POST /api/payments/webhook`
- `POST /api/support/ask`
- `POST /api/eval/actors`
-
