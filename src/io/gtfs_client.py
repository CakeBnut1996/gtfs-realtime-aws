"""Fetches real-time data from the GTFS-Realtime API client for WeGo Transit vehicle positions."""

from __future__ import annotations

from importlib import import_module
from typing import Any

import requests


def fetch_gtfs_realtime_vehicle_positions(api_url: str, timeout_seconds: int = 30) -> list[dict[str, Any]]:
    """Fetch and flatten GTFS-Realtime vehicle entities into plain dictionaries.

    GTFS-Realtime is encoded in protobuf format. This function converts the feed
    into a list of records that can be inserted directly into the raw table.
    """
    try:
        gtfs_realtime_pb2 = import_module("google.transit.gtfs_realtime_pb2")
    except ImportError as exc:
        raise ImportError(
            "gtfs-realtime-bindings is required. Install with `uv add gtfs-realtime-bindings`."
        ) from exc

    if not api_url:
        raise ValueError(
            "GTFS_REALTIME_URL is empty or not configured. Please set a valid GTFS-Realtime feed URL."
        )

    try:
        response = requests.get(api_url, timeout=timeout_seconds)
        response.raise_for_status()
    except requests.exceptions.HTTPError as exc:
        raise RuntimeError(
            f"Failed to fetch GTFS-Realtime data from URL '{api_url}' (HTTP {response.status_code}). "
            "Please check if GTFS_REALTIME_URL environment variable or GitHub secret is correct and accessible."
        ) from exc
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(
            f"Network error while connecting to GTFS-Realtime URL '{api_url}': {exc}"
        ) from exc

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)

    rows: list[dict[str, Any]] = []
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue

        vehicle = entity.vehicle
        trip = vehicle.trip
        descriptor = vehicle.vehicle
        position = vehicle.position

        rows.append(
            {
                "entity_id": entity.id,
                "trip_id": trip.trip_id,
                "route_id": trip.route_id,
                "start_time": trip.start_time,
                "start_date": trip.start_date,
                "vehicle_id": descriptor.id,
                "vehicle_label": descriptor.label,
                "license_plate": descriptor.license_plate,
                "current_stop_sequence": vehicle.current_stop_sequence,
                "stop_id": vehicle.stop_id,
                "current_status": int(vehicle.current_status),
                "vehicle_timestamp": int(vehicle.timestamp),
                "congestion_level": int(vehicle.congestion_level),
                "occupancy_status": int(vehicle.occupancy_status),
                "latitude": float(position.latitude) if vehicle.HasField("position") else None,
                "longitude": float(position.longitude) if vehicle.HasField("position") else None,
                "bearing": float(position.bearing) if vehicle.HasField("position") else None,
                "speed": float(position.speed) if vehicle.HasField("position") else None,
            }
        )

    return rows
