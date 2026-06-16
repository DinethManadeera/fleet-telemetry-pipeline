import asyncio
import json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
import psycopg2
from psycopg2.pool import SimpleConnectionPool
from contextlib import contextmanager

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# PostgreSQL Connection Pool Setup
db_pool = SimpleConnectionPool(
    minconn=1,
    maxconn=20,
    host="localhost",
    database="fleetdb",
    user="postgres",
    password="dineth@123"
)

@contextmanager
def get_pooled_connection():
    conn = db_pool.getconn()
    try:
        yield conn
    finally:
        db_pool.putconn(conn)

# --- FRONTEND ROUTES ---
@app.get("/")
def dashboard():
    return FileResponse("dashboard/index.html")

@app.get("/app.js")
def get_js():
    return FileResponse("dashboard/app.js")

# --- 1. ANALYTICS TELEMETRY ENDPOINT ---
@app.get("/api/analytics")
def get_analytics():
    metrics_query = """
        WITH latest_positions AS (
            SELECT DISTINCT ON (vehicle_id) vehicle_id, speed 
            FROM vehicle_telemetry 
            ORDER BY vehicle_id, timestamp DESC
        )
        SELECT 
            COUNT(*)::INT as total_trucks,
            COALESCE(ROUND(AVG(speed)::NUMERIC, 2), 0.0) as avg_speed,
            COUNT(CASE WHEN speed > 2.0 THEN 1 END)::INT as moving_trucks,
            COUNT(CASE WHEN speed <= 2.0 THEN 1 END)::INT as stopped_trucks
        FROM latest_positions;
    """
    
    alerts_query = """
        SELECT vehicle_id, alert_type, message, timestamp::TEXT 
        FROM fleet_alerts 
        ORDER BY timestamp DESC 
        LIMIT 10;
    """
    
    with get_pooled_connection() as conn:
        with conn.cursor() as cur:
            # Get Metrics 
            cur.execute(metrics_query)
            m_res = cur.fetchone()
            
            # to get recent Alerts 
            cur.execute(alerts_query)
            a_rows = cur.fetchall()
            
    return {
        "metrics": {
            "total_trucks": m_res[0],
            "avg_fleet_speed": m_res[1],
            "active_speeding": m_res[2], # On Going count
            "active_stopped": m_res[3]
        },
        "recent_alerts": [
            {"vehicle_id": r[0], "alert_type": r[1], "message": r[2], "timestamp": r[3]}
            for r in a_rows
        ]
    }

# --- 2. HISTORICAL ROUTE TRACING ENDPOINT ---
@app.get("/api/route/{vehicle_id}")
def get_vehicle_route(vehicle_id: str):
    query = """
        SELECT latitude, longitude, timestamp::TEXT 
        FROM vehicle_telemetry 
        WHERE vehicle_id = %s 
        ORDER BY timestamp ASC;
    """
    with get_pooled_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (vehicle_id,))
            rows = cur.fetchall()
            
    return {
        "vehicle_id": vehicle_id,
        "path": [{"latitude": r[0], "longitude": r[1], "timestamp": r[2]} for r in rows]
    }

# --- 3. WEBSOCKET REAL-TIME STREAM PIPELINE ---
@app.websocket("/ws/live-fleet")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    print("🔌 Dashboard client connected to WebSocket pipeline.")
    
    try:
        while True:
            # (Latest Positions Fetch)
            query = """
                SELECT DISTINCT ON (vehicle_id) vehicle_id, latitude, longitude, speed 
                FROM vehicle_telemetry 
                ORDER BY vehicle_id, timestamp DESC;
            """
            with get_pooled_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query)
                    rows = cur.fetchall()
            
            fleet_data = [
                {"vehicle_id": r[0], "latitude": r[1], "longitude": r[2], "speed": r[3]}
                for r in rows
            ]
            
            # WebSocket send data packets to Frontend 
            await websocket.send_json({
                "type": "FLEET_UPDATE",
                "data": fleet_data
            })
            
            # (Refresh window every 2 second)
            await asyncio.sleep(2)
            
    except WebSocketDisconnect:
        print(" Dashboard client disconnected from WebSocket.")