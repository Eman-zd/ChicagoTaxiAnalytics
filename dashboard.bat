@echo off
cd /d "%~dp0"
dashboard\.venv\Scripts\python.exe -m streamlit run dashboard/app.py --server.port 8501
