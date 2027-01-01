from pathlib import Path
from secrets import token_hex

if __name__ == "__main__":
    path = Path(__file__).with_name(".env")
    if path.exists():
        raise SystemExit("Existing .env kept unchanged.")
    with path.open("x", encoding="ascii") as f:
        for key in ("META_PASSWORD", "FX_PASSWORD", "JWT_SECRET"):
            f.write(f"{key}={token_hex(32)}\n")
    print("Local .env created. Keep it private and retain it across restarts.")
