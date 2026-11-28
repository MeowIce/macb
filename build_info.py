import os

BUILD_ID = "2026-11-28.scan-bounded-1"


def describeBuild():
    return f"{BUILD_ID} ({os.path.abspath(os.path.dirname(__file__))})"
