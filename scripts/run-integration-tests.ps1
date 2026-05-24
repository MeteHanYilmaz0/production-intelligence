$ErrorActionPreference = "Stop"

if (-not (Test-Path ".venv")) {
    python -m venv .venv
}

.\.venv\Scripts\python.exe -m pip install -q -r tests\requirements.txt
.\.venv\Scripts\python.exe -m pytest tests\integration
