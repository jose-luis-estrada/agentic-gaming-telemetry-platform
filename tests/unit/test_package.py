import telemetry


def test_package_exposes_version() -> None:
    assert telemetry.__version__ == "0.0.0"
