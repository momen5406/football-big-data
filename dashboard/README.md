# Football Analytics Dashboard

## Files
- `app.py`: Streamlit dashboard
- `requirements.txt`: Python dependencies
- `.env.example`: example database settings

## Run on Windows PowerShell
Run these commands from the project root (the folder containing `docker-compose.yml`):

```powershell
.\dashboard\.venv\Scripts\python.exe -m pip install -r .\dashboard\requirements.txt
.\dashboard\.venv\Scripts\python.exe -m streamlit run .\dashboard\app.py
```

Then open http://localhost:8501.

The dashboard connects to MySQL at `localhost:3306`, database `football`, user `root`, password `root` by default. These can be overridden with environment variables `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, and `DB_PASSWORD`.

The dashboard discovers existing tables automatically. Analytics pages show available tables without inventing data; empty or not-yet-created tables are reported clearly.
