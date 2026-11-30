"""Pure image standardization and quality measurements."""

from __future__ import annotations

from typing import Any

import numpy as np


def standardize_grayscale(pixels: Any) -> tuple[np.ndarray, dict[str, Any]]:
    """Decode grayscale without silently clipping high-bit-depth source pixels.

    Palette images are first expanded through their stored palette. Integer
    8-bit and 16-bit intensity ranges are preserved; other float ranges are
    rejected unless they are already normalized to [0, 1].
    """
    mode = getattr(pixels, "mode", None)
    palette_decoded = mode in {"P", "PA"}
    if palette_decoded or mode in {"RGBA", "RGBa", "LA", "La"}:
        pixels = pixels.convert("RGB")
    source = np.asarray(pixels)
    source_dtype = str(source.dtype)
    if source.ndim == 3:
        if source.shape[2] >= 3:
            channel_dtype = source.dtype
            luminance = np.rint(source[:, :, 0] * 0.299 + source[:, :, 1] * 0.587 + source[:, :, 2] * 0.114)
            source = luminance.astype(channel_dtype) if np.issubdtype(channel_dtype, np.integer) else luminance
        else:
            source = source[:, :, 0]
    if source.ndim != 2 or not source.size:
        raise ValueError("image must be a non-empty two-dimensional array")
    if source.dtype == np.uint8:
        normalized = source
        intensity_range = [0, 255]
    elif source.dtype == np.uint16:
        normalized = source
        intensity_range = [0, 65535]
    elif np.issubdtype(source.dtype, np.floating):
        if not np.isfinite(source).all():
            raise ValueError("image contains non-finite pixel values")
        if source.size and float(source.min()) >= 0.0 and float(source.max()) <= 1.0:
            normalized = np.rint(source * 65535).astype(np.uint16)
            intensity_range = [0, 65535]
        else:
            raise ValueError("floating-point image values require an explicit intensity mapping")
    elif np.issubdtype(source.dtype, np.integer):
        if source.min() < 0 or source.max() > 65535:
            raise ValueError("integer image pixels outside [0, 65535] require an explicit intensity mapping")
        normalized = source.astype(np.uint16 if source.max() > 255 else np.uint8)
        intensity_range = [0, 65535 if normalized.dtype == np.uint16 else 255]
    else:
        raise ValueError(f"unsupported image pixel type: {source.dtype}")
    gray = np.ascontiguousarray(normalized)
    std = float(np.std(gray.astype(np.float64)))
    return gray, {"width": int(gray.shape[1]), "height": int(gray.shape[0]),
                  "bit_depth": int(gray.dtype.itemsize * 8), "pixel_min": int(gray.min()),
                  "pixel_max": int(gray.max()), "pixel_std": std, "blank_or_constant": std <= 1e-6,
                  "source_mode": mode, "source_dtype": source_dtype,
                  "intensity_range": intensity_range, "palette_decoded": palette_decoded,
                  "intensity_mapping": "normalized_0_1_to_uint16" if np.issubdtype(np.asarray(pixels).dtype, np.floating) else "preserve_integer_range"}
