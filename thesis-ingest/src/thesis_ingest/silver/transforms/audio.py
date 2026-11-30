"""Pure audio transforms shared by local and Spark execution backends."""

from __future__ import annotations

import math
from fractions import Fraction
from typing import Any

import numpy as np
from scipy.signal import resample_poly

from thesis_ingest.silver.transforms.signals import bandpass_signal


def preprocess_audio(samples: np.ndarray, fs: float, target_fs: float | None = None,
                     low_hz: float | None = None, high_hz: float | None = None,
                     peak_normalize: bool = False) -> tuple[np.ndarray, float, dict[str, Any]]:
    """Apply an explicit audio profile while preserving channel layout and amplitude.

    The returned array is always frames-by-channels. Callers must split non-finite
    runs before filtering so filters never bridge missing audio.
    """
    audio = np.asarray(samples, dtype=np.float64)
    if audio.ndim == 1:
        audio = audio[:, None]
    if audio.ndim != 2 or not audio.size:
        raise ValueError("audio must contain at least one frames-by-channels sample")
    if fs <= 0 or not math.isfinite(fs):
        raise ValueError("sampling rate must be finite and positive")
    if not np.isfinite(audio).all():
        raise ValueError("split audio at missing or non-finite samples before preprocessing")
    original_peak = np.max(np.abs(audio), axis=0)
    filtered = audio.copy()
    if low_hz is not None or high_hz is not None:
        if low_hz is None or high_hz is None:
            raise ValueError("both low_hz and high_hz are required for band-pass filtering")
        filtered = np.column_stack([
            bandpass_signal(filtered[:, channel], fs, low_hz, high_hz)
            for channel in range(filtered.shape[1])
        ])
    output_fs = float(fs)
    if target_fs is not None and not math.isclose(fs, target_fs, rel_tol=1e-8):
        if target_fs <= 0:
            raise ValueError("target sampling rate must be positive")
        ratio = Fraction(float(target_fs / fs)).limit_denominator(10000)
        filtered = resample_poly(filtered, ratio.numerator, ratio.denominator, axis=0)
        output_fs = float(target_fs)
    peak = np.max(np.abs(filtered), axis=0) if filtered.size else np.zeros(audio.shape[1])
    scales = np.divide(1.0, peak, out=np.ones_like(peak), where=(peak > 0)) if peak_normalize else np.ones_like(peak)
    result = (filtered * scales[None, :]).astype(np.float32)
    metrics = {
        "n_samples": int(result.shape[0]), "n_channels": int(result.shape[1]),
        "duration_s": float(result.shape[0] / output_fs),
        "peak_before_processing_by_channel": original_peak.astype(float).tolist(),
        "peak_after_processing_by_channel": peak.astype(float).tolist(),
        "normalization_scales_by_channel": scales.astype(float).tolist(),
        "normalized": bool(peak_normalize), "rms_by_channel": np.sqrt(np.mean(result.astype(np.float64) ** 2, axis=0)).tolist(),
        "sqi": 1.0 if result.size else 0.0,
    }
    return result, output_fs, metrics
