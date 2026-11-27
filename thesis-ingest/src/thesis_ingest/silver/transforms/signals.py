"""Pure signal transforms shared by local and Spark execution backends."""

from __future__ import annotations

import math
from fractions import Fraction
from typing import Any

import numpy as np
from scipy.signal import butter, find_peaks, resample_poly, sosfiltfilt


def valid_segments(values: np.ndarray, fs: float, min_segment_s: float = 1.0) -> list[np.ndarray]:
    """Split a 1-D signal at NaN/Inf gaps, preserving valid sample order."""
    signal = np.asarray(values, dtype=np.float64).reshape(-1)
    finite = np.isfinite(signal)
    edges = np.diff(np.r_[False, finite, False].astype(np.int8))
    minimum = max(1, math.ceil(fs * min_segment_s))
    return [signal[start:end].copy() for start, end in zip(np.flatnonzero(edges == 1), np.flatnonzero(edges == -1)) if end - start >= minimum]


def bandpass_signal(values: np.ndarray, fs: float, low_hz: float, high_hz: float, order: int = 4) -> np.ndarray:
    signal = np.asarray(values, dtype=np.float64)
    if fs <= 0 or not math.isfinite(fs):
        raise ValueError("sampling rate must be finite and positive")
    nyquist = fs / 2.0
    low = max(0.01, min(float(low_hz), nyquist * 0.95))
    high = min(float(high_hz), nyquist * 0.95)
    if high <= low:
        raise ValueError(f"band-pass range {low_hz:g}-{high_hz:g} Hz is invalid at {fs:g} Hz")
    sos = butter(order, (low, high), btype="bandpass", fs=fs, output="sos")
    padlen = min(len(signal) - 1, 3 * (2 * len(sos) + 1))
    if padlen < 1:
        return signal.copy()
    return sosfiltfilt(sos, signal, padlen=padlen)


def resample_signal(values: np.ndarray, fs: float, target_fs: float | None) -> tuple[np.ndarray, float]:
    if target_fs is None or math.isclose(fs, target_fs, rel_tol=1e-8):
        return np.asarray(values, dtype=np.float64).copy(), float(fs)
    if target_fs <= 0:
        raise ValueError("target sampling rate must be positive")
    ratio = Fraction(float(target_fs / fs)).limit_denominator(10000)
    return resample_poly(np.asarray(values, dtype=np.float64), ratio.numerator, ratio.denominator), float(target_fs)


def signal_metrics(values: np.ndarray, fs: float, modality: str) -> dict[str, Any]:
    signal = np.asarray(values, dtype=np.float64)
    finite = signal[np.isfinite(signal)]
    if finite.size == 0:
        return {"n_samples": 0, "gap_fraction": 1.0, "flatline_fraction": 1.0,
                "saturation_fraction": 0.0, "peak_count": 0, "heart_rate_bpm": None, "sqi": 0.0}
    gap_fraction = float(1.0 - finite.size / max(signal.size, 1))
    diff = np.diff(finite)
    flatline_fraction = float(np.count_nonzero(np.abs(diff) <= np.finfo(float).eps) / max(diff.size, 1))
    low, high = float(np.min(finite)), float(np.max(finite))
    span = high - low
    tolerance = max(abs(high), abs(low), 1.0) * 1e-6
    saturation_fraction = float(np.count_nonzero((finite >= high - tolerance) | (finite <= low + tolerance)) / finite.size) if span else 1.0
    peaks, _ = find_peaks(finite, distance=max(1, int(fs * 0.3)), prominence=max(float(np.std(finite)) * 0.25, 1e-12))
    duration = finite.size / fs if fs > 0 else 0.0
    heart_rate = float(60.0 * (len(peaks) - 1) / ((peaks[-1] - peaks[0]) / fs)) if modality == "ppg" and len(peaks) > 1 and fs > 0 else None
    plausible_hr = heart_rate is None or 30.0 <= heart_rate <= 220.0
    sqi = float(max(0.0, min(1.0, (1.0 - gap_fraction) * (1.0 - min(flatline_fraction, 1.0)) * (1.0 - min(saturation_fraction, 1.0)) * (1.0 if plausible_hr else 0.35))))
    return {"n_samples": int(signal.size), "duration_s": duration, "gap_fraction": gap_fraction,
            "flatline_fraction": flatline_fraction, "saturation_fraction": saturation_fraction,
            "peak_count": len(peaks), "heart_rate_bpm": heart_rate,
            "heart_rate_plausible": plausible_hr, "min": low, "max": high,
            "mean": float(np.mean(finite)), "std": float(np.std(finite)), "sqi": sqi}


def preprocess_signal(values: np.ndarray, fs: float, modality: str = "ppg", low_hz: float = 0.5,
                      high_hz: float = 8.0, target_fs: float | None = None,
                      min_segment_s: float = 1.0) -> list[tuple[np.ndarray, float, dict[str, Any]]]:
    """Split gaps, filter each continuous segment, optionally resample, and measure quality."""
    results = []
    for segment in valid_segments(values, fs, min_segment_s):
        filtered = bandpass_signal(segment, fs, low_hz, high_hz)
        output, fs_out = resample_signal(filtered, fs, target_fs)
        results.append((output.astype(np.float32), fs_out, signal_metrics(output, fs_out, modality)))
    return results
