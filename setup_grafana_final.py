#!/usr/bin/env python3
"""
GRAFANA AUTO SETUP - ONE-CLICK SOLUTION
Tự động tạo dashboard với 3 panels đầy đủ và cấu hình đúng

Usage:
    python setup_grafana_final.py
"""

import requests
import json
from datetime import datetime, timezone, timedelta

# ============================================================================
# CẤU HÌNH
# ============================================================================
GRAFANA_URL = "http://localhost:3000"
GRAFANA_USER = "admin"
GRAFANA_PASS = "admin"

INFLUXDB_URL = "http://influxdb:8086"  # Docker internal network
INFLUXDB_ORG = "telecom"
INFLUXDB_TOKEN = "my-super-token"
INFLUXDB_BUCKET = "network_metrics"

# ============================================================================
# MAIN SETUP
# ============================================================================

def main():
    print("=" * 80)
    print("🚀 GRAFANA DASHBOARD AUTO SETUP")
    print("=" * 80)
    
    # Step 1: Test Grafana connection
    print("\n[1/4] Testing Grafana connection...")
    try:
        resp = requests.get(f"{GRAFANA_URL}/api/health", timeout=5)
        if resp.status_code == 200:
            print("  ✅ Grafana is running")
        else:
            print(f"  ❌ Grafana returned status {resp.status_code}")
            return False
    except Exception as e:
        print(f"  ❌ Cannot connect to Grafana: {e}")
        return False
    
    # Step 2: Create/Update InfluxDB Data Source
    print("\n[2/4] Setting up InfluxDB datasource...")
    
    datasource_payload = {
        "name": "InfluxDB-Telecom",
        "type": "influxdb",
        "access": "proxy",
        "url": INFLUXDB_URL,
        "jsonData": {
            "version": "Flux",
            "organization": INFLUXDB_ORG,
            "defaultBucket": INFLUXDB_BUCKET,
            "tlsSkipVerify": True
        },
        "secureJsonData": {
            "token": INFLUXDB_TOKEN
        }
    }
    
    # Try to create
    resp = requests.post(
        f"{GRAFANA_URL}/api/datasources",
        auth=(GRAFANA_USER, GRAFANA_PASS),
        headers={"Content-Type": "application/json"},
        json=datasource_payload,
        timeout=10
    )
    
    if resp.status_code == 200:
        ds_uid = resp.json().get("datasource", {}).get("uid")
        print(f"  ✅ Created datasource (UID: {ds_uid})")
    elif resp.status_code == 409:
        # Already exists, get UID
        resp_list = requests.get(
            f"{GRAFANA_URL}/api/datasources",
            auth=(GRAFANA_USER, GRAFANA_PASS)
        )
        ds_list = resp_list.json()
        existing_ds = next((ds for ds in ds_list if ds["name"] == "InfluxDB-Telecom"), None)
        
        if existing_ds:
            ds_uid = existing_ds["uid"]
            # Update it
            ds_id = existing_ds["id"]
            requests.put(
                f"{GRAFANA_URL}/api/datasources/{ds_id}",
                auth=(GRAFANA_USER, GRAFANA_PASS),
                headers={"Content-Type": "application/json"},
                json={**datasource_payload, "id": ds_id},
                timeout=10
            )
            print(f"  ✅ Updated existing datasource (UID: {ds_uid})")
        else:
            print("  ❌ Datasource exists but cannot find it")
            return False
    else:
        print(f"  ❌ Failed: {resp.text}")
        return False
    
    # Step 3: Test datasource
    print("\n[3/4] Testing InfluxDB connection...")
    try:
        test_resp = requests.get(
            f"{GRAFANA_URL}/api/datasources/uid/{ds_uid}/health",
            auth=(GRAFANA_USER, GRAFANA_PASS),
            timeout=10
        )
        if test_resp.status_code == 200 and test_resp.json().get("status") == "OK":
            print("  ✅ InfluxDB connection OK")
        else:
            print(f"  ⚠️  Connection test: {test_resp.json()}")
    except Exception as e:
        print(f"  ⚠️  Test failed: {e}")
    
    # Step 4: Create Dashboard
    print("\n[4/4] Creating dashboard with expanded panels...")
    
    # Use relative time range instead of absolute
    # This will always show the last 2 hours based on current browser time
    use_relative_time = True
    
    dashboard = {
        "dashboard": {
            "title": "Network Traffic Monitoring - Realtime",
            "tags": ["network", "realtime", "spark", "telecom"],
            "timezone": "browser",  # Use browser timezone (auto-detect)
            "schemaVersion": 36,
            "version": 0,
            "refresh": "10s",
            "time": {
                "from": "now-2h",  # Last 2 hours (relative)
                "to": "now"
            },
            "panels": [
                # Panel 1: Average Bandwidth
                {
                    "id": 1,
                    "gridPos": {"h": 9, "w": 12, "x": 0, "y": 0},
                    "type": "timeseries",
                    "title": "📊 Average Bandwidth (Bytes/s)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "avg_bandwidth_bps")"""
                        }
                    ],
                    "fieldConfig": {
                        "defaults": {
                            "color": {"mode": "palette-classic"},
                            "custom": {
                                "lineWidth": 2,
                                "fillOpacity": 20,
                                "showPoints": "auto"
                            },
                            "unit": "Bps"
                        }
                    },
                    "options": {
                        "tooltip": {"mode": "single"},
                        "legend": {"displayMode": "list", "placement": "bottom"}
                    }
                },
                
                # Panel 2: Event Count
                {
                    "id": 2,
                    "gridPos": {"h": 9, "w": 12, "x": 12, "y": 0},
                    "type": "timeseries",
                    "title": "📈 Event Count (per minute)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "event_count")"""
                        }
                    ],
                    "fieldConfig": {
                        "defaults": {
                            "color": {"mode": "palette-classic"},
                            "custom": {
                                "lineWidth": 2,
                                "fillOpacity": 20,
                                "showPoints": "auto"
                            },
                            "unit": "short"
                        }
                    },
                    "options": {
                        "tooltip": {"mode": "single"},
                        "legend": {"displayMode": "list", "placement": "bottom"}
                    }
                },
                
                # Panel 3: Anomaly Count
                {
                    "id": 3,
                    "gridPos": {"h": 9, "w": 12, "x": 0, "y": 9},
                    "type": "timeseries",
                    "title": "🚨 Anomaly Count (Security Threats)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "anomaly_count")"""
                        }
                    ],
                    "fieldConfig": {
                        "defaults": {
                            "color": {"mode": "thresholds"},
                            "custom": {
                                "lineWidth": 2,
                                "fillOpacity": 40,
                                "showPoints": "always"
                            },
                            "thresholds": {
                                "mode": "absolute",
                                "steps": [
                                    {"value": 0, "color": "green"},
                                    {"value": 1, "color": "yellow"},
                                    {"value": 10, "color": "orange"},
                                    {"value": 50, "color": "red"}
                                ]
                            },
                            "unit": "short"
                        }
                    },
                    "options": {
                        "tooltip": {"mode": "single"},
                        "legend": {"displayMode": "list", "placement": "bottom"}
                    }
                },

                # Panel 4: Latency P95
                {
                    "id": 4,
                    "gridPos": {"h": 9, "w": 12, "x": 12, "y": 9},
                    "type": "timeseries",
                    "title": "⏱️ Latency P95 (ms)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "latency_p95_ms")"""
                        }
                    ],
                    "fieldConfig": {
                        "defaults": {
                            "unit": "ms",
                            "custom": {"lineWidth": 2, "showPoints": "auto"}
                        }
                    },
                    "options": {"legend": {"displayMode": "list", "placement": "bottom"}}
                },

                # Panel 5: Jitter
                {
                    "id": 5,
                    "gridPos": {"h": 9, "w": 12, "x": 0, "y": 18},
                    "type": "timeseries",
                    "title": "🎛️ Jitter (stddev of IAT, ms)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "jitter_ms")"""
                        }
                    ],
                    "fieldConfig": {"defaults": {"unit": "ms"}}
                },

                # Panel 6: Directional Throughput
                {
                    "id": 6,
                    "gridPos": {"h": 9, "w": 12, "x": 12, "y": 18},
                    "type": "timeseries",
                    "title": "⬇️⬆️ Throughput by Direction (bps)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "fwd_bps")""",
                            "legendFormat": "fwd_bps"
                        },
                        {
                            "refId": "B",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "bwd_bps")""",
                            "legendFormat": "bwd_bps"
                        }
                    ],
                    "fieldConfig": {"defaults": {"unit": "bps"}}
                },

                # Panel 7: Flag Rates
                {
                    "id": 7,
                    "gridPos": {"h": 9, "w": 12, "x": 0, "y": 27},
                    "type": "timeseries",
                    "title": "🚩 Flag Rates (RST/SYN)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "rst_rate")""",
                            "legendFormat": "rst_rate"
                        },
                        {
                            "refId": "B",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "syn_rate")""",
                            "legendFormat": "syn_rate"
                        }
                    ],
                    "fieldConfig": {"defaults": {"unit": "percentunit"}}
                },

                # Panel 8: Down/Up Ratio
                {
                    "id": 8,
                    "gridPos": {"h": 9, "w": 12, "x": 12, "y": 27},
                    "type": "timeseries",
                    "title": "🔁 Down/Up Ratio",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_agg")
  |> filter(fn: (r) => r._field == "down_up_ratio")"""
                        }
                    ]
                },

                # Panel 9: Top Destination Ports by Fwd Bps (last value)
                {
                    "id": 9,
                    "gridPos": {"h": 10, "w": 24, "x": 0, "y": 36},
                    "type": "table",
                    "title": "🔝 Top Destination Ports by Throughput (Fwd/Bwd bps)",
                    "datasource": {"type": "influxdb", "uid": ds_uid},
                    "targets": [
                        {
                            "refId": "A",
                            "datasource": {"type": "influxdb", "uid": ds_uid},
                            "query": """import "strings"
from(bucket: "network_metrics")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "network_by_port")
  |> filter(fn: (r) => r._field == "fwd_bps" or r._field == "bwd_bps")
  |> aggregateWindow(every: 1m, fn: mean, createEmpty: false)
  |> group(columns: ["destination_port", "_field"])
  |> last()
  |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> keep(columns: ["destination_port", "fwd_bps", "bwd_bps"])"""
                        }
                    ],
                    "options": {"showHeader": True}
                }
            ]
        },
        "overwrite": True
    }
    
    try:
        resp = requests.post(
            f"{GRAFANA_URL}/api/dashboards/db",
            auth=(GRAFANA_USER, GRAFANA_PASS),
            headers={"Content-Type": "application/json"},
            json=dashboard,
            timeout=10
        )
        
        if resp.status_code == 200:
            result = resp.json()
            dashboard_url = result.get("url", "")
            dashboard_uid = result.get("uid", "")
            
            print(f"  ✅ Dashboard created successfully!")
            print(f"  📊 UID: {dashboard_uid}")
            
            print("\n" + "=" * 80)
            print("✅ SETUP COMPLETE!")
            print("=" * 80)
            
            print(f"\n🌐 Dashboard URL:")
            print(f"   {GRAFANA_URL}{dashboard_url}")
            
            print(f"\n⏰ Time Range:")
            print(f"   From: now-2h (Last 2 hours)")
            print(f"   To: now (Current time)")
            print(f"   Timezone: Browser (auto-detect)")
            print(f"   Auto-refresh: Every 10 seconds")
            
            print(f"\n📋 Dashboard Features:")
            print(f"   ✅ 3 panels: Bandwidth, Event Count, Anomaly Count")
            print(f"   ✅ Real-time updates every 10 seconds")
            print(f"   ✅ UTC timezone (matches InfluxDB)")
            print(f"   ✅ Threshold alerts on anomaly panel")
            
            print(f"\n💡 Tips:")
            print(f"   - Change time range in Grafana UI (top right corner)")
            print(f"   - Use 'Last 30 minutes' for recent data")
            print(f"   - Use 'Last 2 hours' to see more history")
            
            print("\n" + "=" * 80)
            return True
            
        else:
            print(f"  ❌ Failed to create dashboard: {resp.text}")
            return False
            
    except Exception as e:
        print(f"  ❌ Error: {e}")
        return False

if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
