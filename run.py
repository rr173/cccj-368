"""Development entry point: `python run.py` serves the scheduling API."""

import os

import uvicorn

from scheduler.api import create_app

app = create_app(os.environ.get("SCHEDULER_DB", "scheduler.sqlite3"))

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.environ.get("PORT", "8000")))
