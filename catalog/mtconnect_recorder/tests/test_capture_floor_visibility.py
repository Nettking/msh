"""Regression tests for M6: the capture floor is visible and configurable, never removable."""

from __future__ import annotations

import logging

import pytest

from catalog.federation.host_resources import GIBIBYTE, PressureThresholds
from catalog.mtconnect_recorder import runtime as recorder_runtime

from .test_recorder_resource_pressure import BASE_URL, SOURCE, _close, _probe, _runtime, _streams_xml


def test_thresholds_can_be_moved_by_environment() -> None:
    thresholds = PressureThresholds.from_environment(
        {"FCP_FREE_SPACE_CRITICAL_GIB": "2", "FCP_FREE_SPACE_PRESSURE_GIB": "3", "FCP_FREE_SPACE_WARNING_GIB": "5.5"}
    )
    assert (thresholds.critical_free_bytes, thresholds.pressure_free_bytes, thresholds.warning_free_bytes) == (
        2 * GIBIBYTE,
        3 * GIBIBYTE,
        round(5.5 * GIBIBYTE),
    )


@pytest.mark.parametrize(
    "environ",
    [
        {"FCP_FREE_SPACE_CRITICAL_GIB": "0"},
        {"FCP_FREE_SPACE_CRITICAL_GIB": "0.5"},
        {"FCP_FREE_SPACE_PRESSURE_GIB": "11", "FCP_FREE_SPACE_CRITICAL_GIB": "12"},
        {"FCP_FREE_SPACE_WARNING_GIB": "nan"},
        {"FCP_FREE_SPACE_PRESSURE_GIB": "many"},
    ],
)
def test_invalid_settings_cannot_weaken_the_floor(environ: dict[str, str], caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.ERROR):
        thresholds = PressureThresholds.from_environment(environ)
    assert thresholds == PressureThresholds()
    assert any("Ignoring free-space threshold settings" in message for message in caplog.messages)


def test_pausing_capture_is_logged_once_per_transition(tmp_path, monkeypatch, caplog) -> None:
    runtime, _guard, _controller, _state = _runtime(tmp_path, monkeypatch, free_bytes=19_000)
    sample_xml = _streams_xml([1])

    class Client:
        def __init__(self, base_url: str, *, timeout: float) -> None:
            del base_url, timeout

        def fetch_current(self) -> str:
            return sample_xml

        def fetch_sample(self, *, from_sequence: int, count: int) -> str:
            del from_sequence, count
            return sample_xml

    try:
        monkeypatch.setattr(recorder_runtime, "MtconnectClient", Client)
        monkeypatch.setattr(runtime, "_load_probe", lambda **_kwargs: _probe())
        with caplog.at_level(logging.WARNING):
            runtime.capture_source(SOURCE, BASE_URL)
            runtime.capture_source(SOURCE, BASE_URL)
    finally:
        _close(runtime)
    paused = [m for m in caplog.messages if "capture paused by local resource pressure" in m]
    assert len(paused) == 1
