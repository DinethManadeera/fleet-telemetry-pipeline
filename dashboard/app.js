// සිතියම මුලින්ම සාමාන්‍ය ස්ථානයක පිහිටුවීම
const map = L.map('map').setView([0, 0], 2);
L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', { maxZoom: 19 }).addTo(map);

let markers = {};
let activeRouteLine = null;
let hasCenteredMap = false; // සිතියම ස්වයංක්‍රීයව දත්ත ඇති ස්ථානයට නාභිගත කිරීමට

// --- DYNAMIC SVG LORRY VECTOR FACTORY ---
function createLorryIcon(color) {
    return L.divIcon({
        html: `
            <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64" width="34" height="34">
                <circle cx="32" cy="32" r="28" fill="white" opacity="0.8" stroke="#cbd5e1" stroke-width="1"/>
                <circle cx="32" cy="32" r="23" fill="${color}" />
                <g fill="white" transform="translate(14, 16) scale(0.7)">
                    <path d="M42,16 L34,16 L34,8 C34,5.8 32.2,4 30,4 L4,4 C1.8,4 0,5.8 0,8 L0,32 C0,34.2 1.8,36 4,36 L6,36 C6,39.3 8.7,42 12,42 C15.3,42 18,39.3 18,36 L30,36 C30,39.3 32.7,42 36,42 C39.3,42 42,39.3 42,36 L46,36 C48.2,36 50,34.2 50,32 L50,24 L42,16 Z M12,38 C10.9,38 10,37.1 10,36 C10,34.9 10.9,34 12,34 C13.1,34 14,34.9 14,36 C14,37.1 13.1,38 12,38 Z M36,38 C34.9,38 34,37.1 34,36 C34,34.9 34.9,34 36,34 C37.1,34 38,34.9 38,36 C38,37.1 37.1,38 36,38 Z M40,24 L44,24 L41.5,19 L37,19 L37,24 L40,24 Z"/>
                </g>
            </svg>
        `,
        className: 'custom-lorry-marker',
        iconSize: [34, 34],
        iconAnchor: [17, 17],
        popupAnchor: [0, -17]
    });
}

// --- STREAM PIPELINE DATA INGESTION (WebSockets) ---
const ws = new WebSocket("ws://" + window.location.host + "/ws/live-fleet");

ws.onopen = () => {
    const connState = document.getElementById("conn-state");
    if (connState) {
        connState.innerText = "PIPELINE ONLINE";
        connState.style.backgroundColor = "#059669";
    }
};

ws.onmessage = (event) => {
    const packet = JSON.parse(event.data);
    if (packet.type === "FLEET_UPDATE") {
        renderFleetMarkers(packet.data);
    }
};

ws.onclose = () => {
    const connState = document.getElementById("conn-state");
    if (connState) {
        connState.innerText = "PIPELINE OFFLINE";
        connState.style.backgroundColor = "#dc2626";
    }
};

function renderFleetMarkers(vehicles) {
    if (!vehicles || vehicles.length === 0) return;

    vehicles.forEach(v => {
        const lat = parseFloat(v.latitude);
        const lon = parseFloat(v.longitude);
        
        if (!isNaN(lat) && !isNaN(lon)) {
            // සිතියම දත්ත තිබෙන නියම ස්ථානයට මුල් වරට රැගෙන යාම (CRITICAL FIX FOR MARKER VISIBILITY)
            if (!hasCenteredMap) {
                map.setView([lat, lon], 12);
                hasCenteredMap = true;
            }

            let iconColor = "#ef4444"; // STOPPED (Default)
            let statusLabel = "STOPPED";
            
            if (v.speed > 80.0) { // Consumer එකේ Alert සීමාව 80.0 නිසා
                iconColor = "#dc2626"; 
                statusLabel = "CRITICAL SPEEDING";
            } else if (v.speed > 2.0) {
                iconColor = "#eab308"; 
                statusLabel = "ON GOING";
            }

            const customLorry = createLorryIcon(iconColor);
            
            if (!markers[v.vehicle_id]) {
                markers[v.vehicle_id] = L.marker([lat, lon], { icon: customLorry }).addTo(map);
            } else {
                markers[v.vehicle_id].setLatLng([lat, lon]);
                markers[v.vehicle_id].setIcon(customLorry);
            }
            
            // Popup Dynamic DOM Object Creation
            const popupContent = document.createElement('div');
            popupContent.style.fontFamily = 'sans-serif';
            popupContent.style.width = '200px';
            
            popupContent.innerHTML = `
                <b style="font-size:14px;color:#1f2937;">Asset: ${v.vehicle_id}</b><br>
                <span style="color:${iconColor};font-weight:bold;font-size:12px;">📊 ${statusLabel}</span><br>
                <small style="color:#6b7280;">Velocity: ${v.speed} km/h</small>
                <hr style="margin:8px 0; border:0; border-top:1px solid #e5e7eb;">
            `;
            
            const traceBtn = document.createElement('button');
            traceBtn.innerText = "Trace Route History";
            traceBtn.style.cssText = "width:100%; background:#2563eb; color:white; border:0; padding:6px; border-radius:4px; font-weight:bold; cursor:pointer; font-size:11px;";
            
            traceBtn.addEventListener('click', () => {
                visualizeRoute(v.vehicle_id);
            });
            
            popupContent.appendChild(traceBtn);
            markers[v.vehicle_id].bindPopup(popupContent);
        }
    });
}

// --- HISTORICAL ROUTE VISUALIZATION ENGINE ---
async function visualizeRoute(vehicleId) {
    try {
        const response = await fetch(`/api/route/${vehicleId}`);
        const data = await response.json();
        
        if (activeRouteLine) {
            map.removeLayer(activeRouteLine);
        }
        
        if (!data.path || data.path.length === 0) {
            alert(`No history coordinates recorded for asset: ${vehicleId}`);
            return;
        }

        const latLngs = data.path.map(pt => [parseFloat(pt.latitude), parseFloat(pt.longitude)]);
        
        activeRouteLine = L.polyline(latLngs, {
            color: '#2563eb',
            weight: 5,
            opacity: 0.85,
            dashArray: '8, 12',
            lineJoin: 'round'
        }).addTo(map);
        
        map.fitBounds(activeRouteLine.getBounds(), { padding: [30, 30] });
    } catch (err) {
        console.error("Historical trace visualization dropped:", err);
    }
}

// --- ANALYTICS LAYER PANEL REFRESH ---
async function pullAnalyticsMetrics() {
    try {
        const response = await fetch("/api/analytics");
        const payload = await response.json();
        
        const m = payload.metrics || {};
        
        if (document.getElementById("stat-total")) document.getElementById("stat-total").innerText = m.total_trucks || 0;
        if (document.getElementById("stat-avg")) document.getElementById("stat-avg").innerText = `${m.avg_fleet_speed || 0} km/h`;
        if (document.getElementById("stat-moving")) document.getElementById("stat-moving").innerText = m.active_speeding || 0;
        if (document.getElementById("stat-stopped")) document.getElementById("stat-stopped").innerText = m.active_stopped || 0;
        
        let alertHTML = "";
        if (payload.recent_alerts && payload.recent_alerts.length > 0) {
            payload.recent_alerts.forEach(a => {
                alertHTML += `
                    <div class="alert-row">
                        <strong>🚨 ALERT: ${a.alert_type}</strong>
                        <span>Asset ${a.vehicle_id}: ${a.message}</span>
                    </div>
                `;
            });
        } else {
            alertHTML = `<p style="font-size:12px; color:#9ca3af;">Listening for incident thresholds...</p>`;
        }
        
        if (document.getElementById("alerts-container")) {
            document.getElementById("alerts-container").innerHTML = alertHTML;
        }
    } catch (err) {
        console.error("Analytics rendering error:", err);
    }
}

// Polling interval for analytics panels
setInterval(pullAnalyticsMetrics, 3000);
pullAnalyticsMetrics();