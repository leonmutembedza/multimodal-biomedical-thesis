"""Pure image standardization and quality measurements."""

from __future__ import annotations

from typing import Any

import numpy as np


def standardize_grayscale(pixels: np.ndarray) -> tuple[np.ndarray, dict[str, Any]]:
    source = np.asarray(pixels)
    if source.ndim == 3:
        if source.shape[2] == 4:
            source = source[:, :, :3]
        if source.shape[2] >= 3:
            source = np.rint(source[:, :, 0] * 0.299 + source[:, :, 1] * 0.587 + source[:, :, 2] * 0.114)
        else:
            source = source[:, :, 0]
    if source.ndim != 2 or not source.size:
        raise ValueError("image must be a non-empty two-dimensional array")
    if source.dtype != np.uint8:
        lo, hi = float(np.nanmin(source)), float(np.nanmax(source))
        if hi <= 1.0 and lo >= 0:
            source = source * 255
        source = np.clip(np.rint(source), 0, 255).astype(np.uint8)
    gray = np.ascontiguousarray(source)
    std = float(np.std(gray.astype(np.float64)))
    return gray, {"width": int(gray.shape[1]), "height": int(gray.shape[0]),
                  "bit_depth": int(gray.dtype.itemsize * 8), "pixel_min": int(gray.min()),
                  "pixel_max": int(gray.max()), "pixel_std": std, "blank_or_constant": std <= 1e-6}
