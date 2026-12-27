"""Region polygons and which pixels of the cube fall inside each one."""

from __future__ import annotations

import json
from dataclasses import dataclass

import numpy as np
import shapely
from fcicube.cube import Cube
from shapely.geometry import shape

GROUP = "2km"  # the thermal channels are on the 2 km grid


@dataclass(frozen=True)
class Region:
    id: str
    name: str
    geometry: object


def load(path: str) -> list[Region]:
    """Reads a GeoJSON file. Each feature needs the properties `id` and `name`."""
    with open(path, encoding="utf-8") as f:
        features = json.load(f)["features"]
    out = [Region(p["properties"]["id"], p["properties"]["name"], shape(p["geometry"])) for p in features]
    if len({r.id for r in out}) != len(out):
        raise ValueError(f"{path}: region ids are not unique")
    return out


def pixel_index(cube: Cube, regions: list[Region]) -> dict[str, np.ndarray]:
    """Region id -> flat indices of the pixels whose centre is inside the region."""
    g = cube.root[GROUP]
    xx, yy = np.meshgrid(g["x"][:], g["y"][:])
    lon, lat = cube.geos().scan_to_lonlat(xx, yy)
    lon, lat = lon.ravel(), lat.ravel()
    out = {}
    for r in regions:
        w, s, e, n = r.geometry.bounds
        near = np.flatnonzero((lon >= w) & (lon <= e) & (lat >= s) & (lat <= n))
        shapely.prepare(r.geometry)
        out[r.id] = near[shapely.contains_xy(r.geometry, lon[near], lat[near])]
    return out
