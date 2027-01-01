"""Disposable Airflow and PostgreSQL integration suite. No local .env required."""
import os
from pathlib import Path
import secrets
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
IMAGE = "postgres:17@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57"


def docker(*args, **kw):
    return subprocess.check_output(["docker", *args], text=True, **kw).strip()


def run():
    tag = "fx-check-" + secrets.token_hex(6)
    password = secrets.token_hex(24)
    env = dict(os.environ, POSTGRES_PASSWORD=password, FX_PASSWORD=password,
               META_PASSWORD=secrets.token_hex(24), JWT_SECRET=secrets.token_hex(32))
    docker("compose", "-f", str(ROOT/"compose.yaml"), "config", "--quiet", env=env)
    docker("network", "create", "--internal", tag)
    container = None
    try:
        container = docker("run", "-d", "--rm", "--network", tag, "--network-alias", "warehouse",
                           "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=fx_disposable", IMAGE, env=env)
        for _ in range(90):
            try:
                docker("exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres")
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise TimeoutError("PostgreSQL startup")
        mounts = []
        for folder in ("dags", "sql", "tests"):
            mounts.extend(["-v", f"{ROOT / folder}:/opt/airflow/{folder}:ro"])
        print(docker("run", "--rm", "--network", tag, "--entrypoint", "python", *mounts,
                     "-e", "PYTHONPATH=/opt/airflow/dags", "-e", "FX_HOST=warehouse",
                     "-e", "FX_USER=postgres", "-e", "FX_PASSWORD", "-e", "FX_PORT=5432",
                     "-e", "FX_DB=fx_disposable", os.getenv("FX_TEST_IMAGE", "fx-test:local"),
                     "/opt/airflow/tests/integration.py", env=env))
        for folder in ("sql", "tests"):
            docker("cp", str(ROOT / folder), container + ":/tmp/" + folder)
        result = docker("exec", container, "psql", "-X", "-U", "postgres", "-d", "fx_disposable",
                        "-v", "ON_ERROR_STOP=1", "-f", "/tmp/tests/replay.sql")
        if not result.endswith("ROLLBACK"):
            raise RuntimeError("Replay test did not roll back")
        print("PASS SQL replay, correction and rollback")
    finally:
        if container:
            docker("stop", container)
        docker("network", "rm", tag)


if __name__ == "__main__":
    run()
