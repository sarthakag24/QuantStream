"""Start the whole QuantStream pipeline with one command. Stop it with Ctrl+C."""
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOGS = ROOT / "logs"
PY = sys.executable

# name -> command. The producer is last, so every reader is ready before data flows.
SERVICES = {
    "api": [PY, "-m", "uvicorn", "main:app", "--app-dir", "src/api"],
    "dashboard": [PY, "-m", "streamlit", "run", "dashboard/app.py",
                  "--server.headless", "true"],
    "analytics": [PY, "src/analytics/analytics_consumer.py"],
    "risk": [PY, "src/risk/risk_consumer.py"],
    "anomaly": [PY, "src/anomaly/anomaly_consumer.py"],
    "storage": [PY, "src/database/storage_consumer.py"],
    "producer": [PY, "src/producer/market_producer.py"],
}
PAUSE_SECONDS = 2


def main():
    LOGS.mkdir(exist_ok=True)
    subprocess.run(["docker", "compose", "up", "-d"], cwd=ROOT, check=True)

    env = {**os.environ, "PYTHONUNBUFFERED": "1"}  # write logs immediately
    processes = {}
    reported = set()
    try:
        for name, command in SERVICES.items():
            log = open(LOGS / f"{name}.log", "w")
            processes[name] = subprocess.Popen(
                command, cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                stdout=log, stderr=subprocess.STDOUT,
            )
            print(f"started {name}")
            time.sleep(PAUSE_SECONDS)

        print("\nDashboard: http://localhost:8501")
        print("API docs:  http://127.0.0.1:8000/docs")
        print("Logs are in the logs folder. Press Ctrl+C to stop everything.\n")

        while True:
            time.sleep(2)
            for name, process in processes.items():
                code = process.poll()
                if code not in (None, 0) and name not in reported:
                    reported.add(name)
                    print(f"{name} stopped with error code {code}. See logs/{name}.log")
    except KeyboardInterrupt:
        print("\nStopping everything...")
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        for process in processes.values():
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()


if __name__ == "__main__":
    main()