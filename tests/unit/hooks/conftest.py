import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

HOOK_PATH = Path(__file__).resolve().parents[3] / ".claude" / "hooks" / "guard_bash.py"


@pytest.fixture(scope="session")
def guard_bash() -> ModuleType:
    spec = importlib.util.spec_from_file_location("guard_bash", HOOK_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["guard_bash"] = module
    spec.loader.exec_module(module)
    return module
