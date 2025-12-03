import pandas as pd
import folium
from folium.plugins import MarkerCluster
import os
import webbrowser
from pathlib import Path

# Read parquet output from Spark
parquet_path = "output/dcfc_stations_h3"

df = pd.read_parquet(parquet_path)

# Only keep rows with valid lat/lon
df = df.dropna(subset=["lat", "lon"])

if df.empty:
    raise ValueError("No rows with lat/lon found in dcfc_stations_h3")

# Compute map center (mean of all lat/lon)
center_lat = df["lat"].mean()
center_lon = df["lon"].mean()

# Folium map with OpenStreetMap tiles
m = folium.Map(
    location=[center_lat, center_lon],
    zoom_start=7,         
    tiles="OpenStreetMap",
)

marker_cluster = MarkerCluster().add_to(m)

# Marker for each DCFC station
for _, row in df.iterrows():
    name = row.get("name", "Unknown station")
    lat = row["lat"]
    lon = row["lon"]
    ports = row.get("dc_fast_ports", "N/A")
    h3_cell = row.get("h3_cell", "N/A")

    address_parts = [
        row.get("street", ""),
        row.get("city", ""),
        row.get("state", ""),
        str(row.get("zip", "")),
    ]
    address = ", ".join(p for p in address_parts if p)

    popup_html = f"""
    <b>{name}</b><br>
    {address}<br>
    DC fast ports: {ports}<br>
    H3 cell: {h3_cell}
    """

    folium.CircleMarker(
        location=[lat, lon],
        radius=4,
        popup=popup_html,
        tooltip=name,
        fill=True,
        fill_opacity=0.8,
    ).add_to(marker_cluster)

# Save to HTML
output_file = "dcfc_map.html"
m.save(output_file)

# Open file in browser
full_path = Path(output_file).resolve()
print(f"Map saved to {full_path}")
webbrowser.open(f"file://{full_path}")
