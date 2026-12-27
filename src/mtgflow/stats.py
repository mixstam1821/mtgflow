"""One slot of the cube -> one row of statistics per region."""

from __future__ import annotations

import numpy as np
import xarray as xr
from fcicube import brightness_temperature

from .settings import Thresholds


def _r(v, digits):
    return None if v is None or not np.isfinite(v) else round(float(v), digits)


def region_rows(ds: xr.Dataset, slot: int, pixels: dict[str, np.ndarray], th: Thresholds) -> list[dict]:
    """`ds` is the 2 km group of the cube.

    * bt_min_k, bt_mean_k: brightness temperature at 10.5 um (cloud tops, or the ground if clear)
    * cold_fraction, deep_fraction: part of the valid pixels colder than each threshold
    * overshoot_fraction: part that is colder than deep_bt_k AND warmer at 6.3 um than at 10.5 um.
      This happens when a cloud top reaches the tropopause, which is typical of strong storms.
    """
    one = ds[["ir_105", "wv_63"]].isel(time=slot)
    ir = brightness_temperature(one, "ir_105").values.ravel()
    wv = brightness_temperature(one, "wv_63").values.ravel()
    rows = []
    for region_id, idx in pixels.items():
        if idx.size == 0:
            continue
        a, b = ir[idx], wv[idx]
        ok = np.isfinite(a) & np.isfinite(b)
        a, b, n = a[ok], b[ok], int(ok.sum())
        deep = a < th.deep_bt_k
        rows.append(
            {
                "region_id": region_id,
                "pixels": int(idx.size),
                "valid_fraction": _r(n / idx.size, 4),
                "bt_min_k": _r(a.min(), 2) if n else None,
                "bt_mean_k": _r(a.mean(), 2) if n else None,
                "cold_fraction": _r((a < th.cold_bt_k).mean(), 4) if n else None,
                "deep_fraction": _r(deep.mean(), 4) if n else None,
                "overshoot_fraction": _r((deep & (b > a)).mean(), 4) if n else None,
            }
        )
    return rows
