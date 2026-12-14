@echo off
echo Starting GovData Observability API (FastAPI backend)...
cd /d %~dp0
call .venv\Scripts\activate.bat
uvicorn backend.main:app --host 127.0.0.1 --port 8000 --reload
