-- Core Tracking Telemetry
CREATE TABLE IF NOT EXISTS vehicle_telemetry (
    id SERIAL PRIMARY KEY,
    vehicle_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    speed DOUBLE PRECISION DEFAULT 0.0
);

-- Index for real-time tracking (Latest position fetches)
CREATE INDEX IF NOT EXISTS idx_vehicle_vid_ts 
ON vehicle_telemetry (vehicle_id, timestamp DESC);

-- Index for Route Visualization (Chronological sequence retrieval)
CREATE INDEX IF NOT EXISTS idx_vehicle_route_trace 
ON vehicle_telemetry (vehicle_id, timestamp ASC);

-- Dedicated High-speed Alerts Log Table
CREATE TABLE IF NOT EXISTS fleet_alerts (
    id SERIAL PRIMARY KEY,
    vehicle_id VARCHAR(50) NOT NULL,
    alert_type VARCHAR(50) NOT NULL,    -- e.g., 'SPEEDING'
    message TEXT NOT NULL,
    timestamp TIMESTAMP NOT NULL
);

-- Index for live alert polling/analytics panels
CREATE INDEX IF NOT EXISTS idx_fleet_alerts_ts 
ON fleet_alerts (timestamp DESC);