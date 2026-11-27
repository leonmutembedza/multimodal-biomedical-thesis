"""Pure audio transforms shared by local and Spark execution backends."""

from __future__ import annotations

import math
from fractions import Fraction
from typing import Any

import numpy as np
from scipy.signal import resample_poly

from thesis_ingest.silver.transforms.signals import bandpass_signal


def preprocess_audio(samples: np.ndarray, fs: float, target_fs: float | None = None,
                     low_hz: float = 25.0, high_hz: float = 400.0,
                     peak_normalize: bool = True) -> tuple[np.ndarray, float, dict[str, Any]]:
    audio = np.asarray(samples, dtype=np.float64)
    if audio.ndim == 2:
        audio = np.mean(audio, axis=1)
    if audio.ndim != 1 or audio.size == 0:
        raise ValueError("audio must contain at least one mono or multichannel sample")
    nonfinite = int(audio.size - np.count_nonzero(np.isfinite(audio)))
    audio = np.nan_to_num(audio, nan=0.0, posinf=0.0, neginf=0.0)
    audio -= float(np.mean(audio))
    original_peak = float(np.max(np.abs(audio)))
    filtered = bandpass_signal(audio, fs, low_hz, high_hz)
    output_fs = float(fs)
    if target_fs is not None and not math.isclose(fs, target_fs, rel_tol=1e-8):
        ratio = Fraction(float(target_fs / fs)).limit_denominator(10000)
        filtered = resample_poly(filtered, ratio.numerator, ratio.denominator)
        output_fs = float(target_fs)
    peak = float(np.max(np.abs(filtered))) if filtered.size else 0.0
    scale = 1.0 / peak if peak_normalize and peak > 0 else 1.0
    result = (filtered * scale).astype(np.float32)
    metrics = {"n_samples": int(result.size), "duration_s": float(result.size / output_fs),
               "peak_before_normalize": original_peak, "peak_after_normalize": float(np.max(np.abs(result))),
               "normalization_scale": scale, "nonfinite_samples": nonfinite,
               "rms": float(np.sqrt(np.mean(result.astype(np.float64) ** 2))),
               "sqi": 1.0 if nonfinite == 0 and result.size else 0.0}
    return result, output_fs, metrics
