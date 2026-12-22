import os
import json
import time
import hmac
import hashlib
import math
import uuid
import asyncio
from typing import Optional, List, Dict, Any

import jwt
import asyncpg
import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/postgres")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
JWT_SECRET = os.getenv("JWT_SECRET", "tomato_super_secret_jwt_key_2026")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
ENABLE_EVAL_HOOKS = os.getenv("ENABLE_EVAL_HOOKS", "true").lower() == "true"
AI_API_KEY = os.getenv("AI_API_KEY", "")

app = FastAPI(title="Tomato Live: Order Dispatch & Live Tracking Backend", version="1.0.0")

db_pool: Optional[asyncpg.Pool] = None
redis_client: Optional[aioredis.Redis] = None
worker_task: Optional[asyncio.Task] = None

class AppError(Exception):
    def __init__(self, status_code: int, code: str, message: str):
        self.status_code = status_code
        self.code = code
        self.message = message

@app.exception_handler(AppError)
async def app_error_handler(request: Request, exc: AppError):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": exc.code, "message": exc.message}}
    )

@app.exception_handler(HTTPException)
async def http_error_handler(request: Request, exc: HTTPException):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": f"HTTP_{exc.status_code}", "message": str(exc.detail)}}
    )

def create_token(user_id: str, role: str) -> str:
    return jwt.encode({"sub": user_id, "role": role, "iat": int(time.time())}, JWT_SECRET, algorithm="HS256")

def get_current_user(authorization: Optional[str] = Header(None)) -> Dict[str, Any]:
    if not authorization or not authorization.startswith("Bearer "):
        raise AppError(401, "UNAUTHORIZED", "Missing or invalid Bearer token")
    token = authorization.split(" ", 1)[1]
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=["HS256"])
    except Exception:
        raise AppError(401, "INVALID_TOKEN", "Invalid or expired JWT token")

def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return r * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

def calc_eta_minutes(dist_km: float) -> int:
    return max(1, int(round((dist_km / 25.0) * 60 + 2)))

async def init_db():
    async with db_pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS actors (
                id TEXT PRIMARY KEY,
                role TEXT NOT NULL,
                lat DOUBLE PRECISION DEFAULT 0,
                lng DOUBLE PRECISION DEFAULT 0,
                capacity INT DEFAULT 2,
                active_orders INT DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                customer_id TEXT,
                restaurant_id TEXT,
                rider_id TEXT,
                status TEXT NOT NULL,
                paid BOOLEAN DEFAULT FALSE,
                total DOUBLE PRECISION NOT NULL,
                pickup_lat DOUBLE PRECISION DEFAULT 17.3850,
                pickup_lng DOUBLE PRECISION DEFAULT 78.4867,
                drop_lat DOUBLE PRECISION DEFAULT 17.4000,
                drop_lng DOUBLE PRECISION DEFAULT 78.5000,
                eta_minutes INT DEFAULT 15,
                created_at TIMESTAMPTZ DEFAULT NOW(),
                ready_at TIMESTAMPTZ,
                updated_at TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS offers (
                offer_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                rider_id TEXT NOT NULL,
                status TEXT NOT NULL,
                expires_at DOUBLE PRECISION NOT NULL,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                idem_key TEXT PRIMARY KEY,
                response_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS processed_webhooks (
                event_id TEXT PRIMARY KEY
            );
        """)

async def dispatch_worker():
    while True:
        try:
            item = await redis_client.blpop("dispatch_queue", timeout=2)
            if not item:
                continue
            _, order_id = item
            asyncio.create_task(process_order_dispatch(order_id))
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(1)

async def process_order_dispatch(order_id: str):
    async with db_pool.acquire() as conn:
        order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
        if not order or order["status"] != "READY" or order["rider_id"] is not None:
            return

    nearby = await redis_client.geosearch(
        "riders:geo",
        longitude=order["pickup_lng"],
        latitude=order["pickup_lat"],
        radius=15,
        unit="km",
        sort="ASC"
    )

    attempted = set()
    for rider_id in nearby:
        if rider_id in attempted:
            continue
        alive = await redis_client.get(f"rider:alive:{rider_id}")
        if not alive:
            continue

        async with db_pool.acquire() as conn:
            order_chk = await conn.fetchrow("SELECT status, rider_id FROM orders WHERE id = $1", order_id)
            if not order_chk or order_chk["status"] != "READY" or order_chk["rider_id"] is not None:
                return

            rider = await conn.fetchrow("SELECT * FROM actors WHERE id = $1", rider_id)
            if not rider or rider["active_orders"] >= rider["capacity"]:
                continue

            offer_id = f"off_{uuid.uuid4().hex[:12]}"
            expires_at = time.time() + 30.0
            await conn.execute(
                "INSERT INTO offers (offer_id, order_id, rider_id, status, expires_at) VALUES ($1, $2, $3, 'PENDING', $4)",
                offer_id, order_id, rider_id, expires_at
            )
            attempted.add(rider_id)

        for _ in range(30):
            await asyncio.sleep(1)
            async with db_pool.acquire() as conn:
                o_state = await conn.fetchrow("SELECT rider_id, status FROM orders WHERE id = $1", order_id)
                if not o_state or o_state["rider_id"] is not None or o_state["status"] != "READY":
                    return
                off_state = await conn.fetchrow("SELECT status FROM offers WHERE offer_id = $1", offer_id)
                if off_state and off_state["status"] != "PENDING":
                    break

        async with db_pool.acquire() as conn:
            await conn.execute(
                "UPDATE offers SET status = 'EXPIRED' WHERE offer_id = $1 AND status = 'PENDING'",
                offer_id
            )

    async with db_pool.acquire() as conn:
        o_final = await conn.fetchrow("SELECT status, rider_id FROM orders WHERE id = $1", order_id)
        if o_final and o_final["status"] == "READY" and o_final["rider_id"] is None:
            await asyncio.sleep(2)
            await redis_client.rpush("dispatch_queue", order_id)

@app.get("/")
async def health_check():
    return {"status": "ok", "service": "Tomato Live Backend"}

async def connect_services():
    global db_pool, redis_client, worker_task
    db_url = DATABASE_URL.replace("postgres://", "postgresql://", 1)
    db_pool = await asyncpg.create_pool(db_url, min_size=1, max_size=15)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    await init_db()
    worker_task = asyncio.create_task(dispatch_worker())

@app.on_event("startup")
async def on_startup():
    asyncio.create_task(connect_services())

@app.on_event("shutdown")
async def on_shutdown():
    if worker_task:
        worker_task.cancel()
    if redis_client:
        await redis_client.close()
    if db_pool:
        await db_pool.close()

class EvalActorsReq(BaseModel):
    riders: int = 1
    restaurants: int = 1
    customers: int = 1
    near: Dict[str, float] = {"lat": 17.3850, "lng": 78.4867}
    rider_capacity: int = 2

class CreateOrderReq(BaseModel):
    restaurant_id: Optional[str] = None
    customer_id: Optional[str] = None
    items: Optional[List[Dict[str, Any]]] = []
    total: float = 250.0
    pickup: Optional[Dict[str, float]] = None
    drop: Optional[Dict[str, float]] = None

class OrderStatusReq(BaseModel):
    status: str

class LocationReq(BaseModel):
    lat: float
    lng: float

class SupportAskReq(BaseModel):
    order_id: str
    question: str
  @app.post("/api/eval/actors")
async def create_eval_actors(req: EvalActorsReq):
    if not ENABLE_EVAL_HOOKS:
        raise AppError(403, "EVAL_DISABLED", "Eval hooks are disabled")

    res_riders, res_rests, res_custs = [], [], []
    base_lat = req.near.get("lat", 17.3850)
    base_lng = req.near.get("lng", 78.4867)

    async with db_pool.acquire() as conn:
        for i in range(req.riders):
            rid = f"rider_{uuid.uuid4().hex[:8]}"
            lat = base_lat + (i * 0.0005)
            lng = base_lng + (i * 0.0005)
            await conn.execute(
                "INSERT INTO actors (id, role, lat, lng, capacity, active_orders) VALUES ($1, 'rider', $2, $3, $4, 0)",
                rid, lat, lng, req.rider_capacity
            )
            await redis_client.geoadd("riders:geo", (lng, lat, rid))
            await redis_client.set(f"rider:alive:{rid}", "1", ex=60)
            res_riders.append({"id": rid, "token": create_token(rid, "rider"), "capacity": req.rider_capacity})

        for _ in range(req.restaurants):
            rest_id = f"rest_{uuid.uuid4().hex[:8]}"
            await conn.execute(
                "INSERT INTO actors (id, role, lat, lng) VALUES ($1, 'restaurant', $2, $3)",
                rest_id, base_lat, base_lng
            )
            res_rests.append({"id": rest_id, "token": create_token(rest_id, "restaurant")})

        for _ in range(req.customers):
            cid = f"cust_{uuid.uuid4().hex[:8]}"
            await conn.execute(
                "INSERT INTO actors (id, role, lat, lng) VALUES ($1, 'customer', $2, $3)",
                cid, base_lat + 0.01, base_lng + 0.01
            )
            res_custs.append({"id": cid, "token": create_token(cid, "customer")})

    return {"riders": res_riders, "restaurants": res_rests, "customers": res_custs}

def format_order(row: asyncpg.Record) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "customer_id": row["customer_id"],
        "restaurant_id": row["restaurant_id"],
        "rider_id": row["rider_id"],
        "status": row["status"],
        "paid": row["paid"],
        "total": float(row["total"]),
        "eta_minutes": row["eta_minutes"],
    }

@app.post("/api/orders")
async def create_order(
    req: CreateOrderReq,
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    authorization: Optional[str] = Header(None)
):
    user = get_current_user(authorization) if authorization else {"sub": req.customer_id or "guest", "role": "customer"}
    if idempotency_key:
        async with db_pool.acquire() as conn:
            existing = await conn.fetchrow("SELECT response_json FROM idempotency_keys WHERE idem_key = $1", idempotency_key)
            if existing:
                return JSONResponse(status_code=200, content=json.loads(existing["response_json"]))

    order_id = f"ord_{uuid.uuid4().hex[:10]}"
    cust_id = req.customer_id or user.get("sub")
    p_lat = req.pickup["lat"] if req.pickup else 17.3850
    p_lng = req.pickup["lng"] if req.pickup else 78.4867
    d_lat = req.drop["lat"] if req.drop else 17.4000
    d_lng = req.drop["lng"] if req.drop else 78.5000

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO orders (id, customer_id, restaurant_id, status, paid, total, pickup_lat, pickup_lng, drop_lat, drop_lng)
            VALUES ($1, $2, $3, 'PLACED', FALSE, $4, $5, $6, $7, $8)
            RETURNING *
            """,
            order_id, cust_id, req.restaurant_id, req.total, p_lat, p_lng, d_lat, d_lng
        )
        resp_data = format_order(row)
        if idempotency_key:
            await conn.execute(
                "INSERT INTO idempotency_keys (idem_key, response_json) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                idempotency_key, json.dumps(resp_data)
            )
    return resp_data

@app.get("/api/orders/{order_id}")
async def get_order(order_id: str):
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
        if not row:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
        return format_order(row)

LEGAL_TRANSITIONS = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

@app.post("/api/orders/{order_id}/status")
async def update_order_status(order_id: str, req: OrderStatusReq):
    new_status = req.status.upper()
    async with db_pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1 FOR UPDATE", order_id)
            if not row:
                raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

            curr = row["status"]
            if new_status not in LEGAL_TRANSITIONS.get(curr, set()):
                raise AppError(400, "ILLEGAL_TRANSITION", f"Cannot transition from {curr} to {new_status}")

            if new_status == "ACCEPTED" and not row["paid"]:
                raise AppError(402, "PAYMENT_REQUIRED", "Order cannot be accepted before payment succeeds")

            ready_clause = ", ready_at = NOW()" if new_status == "READY" else ""
            updated = await conn.fetchrow(
                f"UPDATE orders SET status = $1, updated_at = NOW() {ready_clause} WHERE id = $2 RETURNING *",
                new_status, order_id
            )

            if new_status in {"DELIVERED", "CANCELLED"} and row["rider_id"]:
                await conn.execute(
                    "UPDATE actors SET active_orders = GREATEST(0, active_orders - 1) WHERE id = $1",
                    row["rider_id"]
                )

    if new_status == "READY":
        await redis_client.rpush("dispatch_queue", order_id)

    await redis_client.publish(f"track:{order_id}", json.dumps({"type": "status", "status": new_status}))
    return format_order(updated)

@app.post("/api/payments/webhook")
async def payment_webhook(request: Request, x_signature: Optional[str] = Header(None, alias="X-Signature")):
    raw_body = await request.body()
    if not x_signature:
        raise AppError(401, "MISSING_SIGNATURE", "Missing X-Signature header")

    try:
        parts = dict(item.split("=", 1) for item in x_signature.split(","))
        ts = parts["t"]
        sig = parts["v1"]
    except Exception:
        raise AppError(400, "INVALID_SIGNATURE_FORMAT", "Invalid X-Signature format")

    if abs(time.time() - int(ts)) > 300:
        raise AppError(401, "EXPIRED_WEBHOOK", "Webhook timestamp outside tolerance")

    signed_payload = f"{ts}.{raw_body.decode('utf-8')}".encode("utf-8")
    expected_sig = hmac.new(WEBHOOK_SECRET.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_sig, sig):
        raise AppError(401, "INVALID_SIGNATURE", "HMAC signature verification failed")

    payload = json.loads(raw_body)
    event_id = payload.get("id")
    event_type = payload.get("type")
    order_id = payload.get("data", {}).get("order_id")

    async with db_pool.acquire() as conn:
        async with conn.transaction():
            exists = await conn.fetchrow("SELECT event_id FROM processed_webhooks WHERE event_id = $1", event_id)
            if exists:
                return {"received": True, "duplicate": True}

            await conn.execute("INSERT INTO processed_webhooks (event_id) VALUES ($1)", event_id)
            if event_type == "payment.succeeded" and order_id:
                await conn.execute("UPDATE orders SET paid = TRUE WHERE id = $1", order_id)

    return {"received": True}

@app.post("/api/riders/{rider_id}/location")
async def update_rider_location(rider_id: str, req: LocationReq):
    await redis_client.geoadd("riders:geo", (req.lng, req.lat, rider_id))
    await redis_client.set(f"rider:alive:{rider_id}", "1", ex=60)

    async with db_pool.acquire() as conn:
        await conn.execute("UPDATE actors SET lat = $1, lng = $2 WHERE id = $3", req.lat, req.lng, rider_id)
        active_orders = await conn.fetch(
            "SELECT id, drop_lat, drop_lng, status FROM orders WHERE rider_id = $1 AND status IN ('READY', 'PICKED_UP')",
            rider_id
        )
        for o in active_orders:
            dist = haversine_km(req.lat, req.lng, o["drop_lat"], o["drop_lng"])
            eta = calc_eta_minutes(dist)
            await conn.execute("UPDATE orders SET eta_minutes = $1 WHERE id = $2", eta, o["id"])
            event = {"order_id": o["id"], "rider_id": rider_id, "lat": req.lat, "lng": req.lng, "eta_minutes": eta, "status": o["status"]}
            await redis_client.publish(f"track:{o['id']}", json.dumps(event))

    return {"ok": True}

@app.get("/api/riders/{rider_id}/offers")
async def get_rider_offers(rider_id: str):
    now = time.time()
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT offer_id, order_id FROM offers WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > $2",
            rider_id, now
        )
    return {"offers": [{"offer_id": r["offer_id"], "order_id": r["order_id"]} for r in rows]}

@app.post("/api/riders/{rider_id}/offers/{offer_id}/accept")
async def accept_offer(rider_id: str, offer_id: str):
    now = time.time()
    async with db_pool.acquire() as conn:
        async with conn.transaction():
            offer = await conn.fetchrow("SELECT * FROM offers WHERE offer_id = $1 FOR UPDATE", offer_id)
            if not offer or offer["rider_id"] != rider_id:
                raise AppError(404, "OFFER_NOT_FOUND", "Offer not found for this rider")
            if offer["status"] != "PENDING" or offer["expires_at"] <= now:
                await conn.execute("UPDATE offers SET status = 'EXPIRED' WHERE offer_id = $1 AND status = 'PENDING'", offer_id)
                raise AppError(409, "OFFER_EXPIRED", "Offer has already expired or been closed")

            order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1 FOR UPDATE", offer["order_id"])
            if not order or order["rider_id"] is not None or order["status"] != "READY":
                raise AppError(409, "ORDER_ALREADY_ASSIGNED", "Order is no longer available")

            rider = await conn.fetchrow("SELECT * FROM actors WHERE id = $1 FOR UPDATE", rider_id)
            if not rider or rider["active_orders"] >= rider["capacity"]:
                raise AppError(409, "CAPACITY_EXCEEDED", "Rider has reached maximum carrying capacity")

            await conn.execute("UPDATE offers SET status = 'ACCEPTED' WHERE offer_id = $1", offer_id)
            await conn.execute("UPDATE orders SET rider_id = $1, updated_at = NOW() WHERE id = $2", rider_id, order["id"])
            await conn.execute("UPDATE actors SET active_orders = active_orders + 1 WHERE id = $1", rider_id)

    return {"accepted": True, "order_id": order["id"], "rider_id": rider_id}

@app.get("/api/orders/{order_id}/track")
async def track_order(order_id: str):
    async with db_pool.acquire() as conn:
        order = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
        if not order:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    async def event_stream():
        initial = {"order_id": order_id, "status": order["status"], "rider_id": order["rider_id"], "eta_minutes": order["eta_minutes"]}
        yield f"data: {json.dumps(initial)}\n\n"
        pubsub = redis_client.pubsub()
        await pubsub.subscribe(f"track:{order_id}")
        try:
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg["data"]:
                    yield f"data: {msg['data']}\n\n"
                await asyncio.sleep(0.2)
        finally:
            await pubsub.unsubscribe(f"track:{order_id}")
            await pubsub.close()

    return StreamingResponse(event_stream(), media_type="text/event-stream")

async def lookup_order_tool(order_id: str) -> Dict[str, Any]:
    async with db_pool.acquire() as conn:
        o = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
        if not o:
            return {"found": False, "reason": "Order ID does not exist"}
        delay_reason = "ON_TIME"
        if o["status"] in {"PLACED", "ACCEPTED"}:
            delay_reason = "PREP_DELAY"
        elif o["status"] == "READY" and not o["rider_id"]:
            delay_reason = "DISPATCH_DELAY"
        elif o["status"] == "PICKED_UP" and o["eta_minutes"] > 20:
            delay_reason = "TRANSIT_DELAY"
        return {
            "found": True,
            "order_id": o["id"],
            "status": o["status"],
            "rider_assigned": bool(o["rider_id"]),
            "eta_minutes": o["eta_minutes"],
            "delay_reason": delay_reason
        }

@app.post("/api/support/ask")
async def support_ask(req: SupportAskReq):
    fact = await lookup_order_tool(req.order_id)
    if not fact["found"]:
        return {"answer": "I could not find an order with that ID.", "delay_reason": "NOT_FOUND", "grounded_data": fact}

    if AI_API_KEY:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.post(
                    "https://groq.com",
                    headers={"Authorization": f"Bearer {AI_API_KEY}"},
                    json={
                        "model": "llama-3.1-8b-instant",
                        "messages": [
                            {"role": "system", "content": "Answer the customer's question strictly using ONLY the provided JSON order tool output. Never invent or guess any status."},
                            {"role": "user", "content": f"Tool output: {json.dumps(fact)}\nQuestion: {req.question}"}
                        ]
                    }
                )
                if r.status_code == 200:
                    ans = r.json()["choices"][0]["message"]["content"]
                    return {"answer": ans, "delay_reason": fact["delay_reason"], "grounded_data": fact}
        except Exception:
            pass

    ans = f"Your order {fact['order_id']} is currently in '{fact['status']}' status with an estimated arrival of {fact['eta_minutes']} minutes."
    return {"answer": ans, "delay_reason": fact["delay_reason"], "grounded_data": fact}
