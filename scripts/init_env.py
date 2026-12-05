"""Generate deployment secrets without printing them or overwriting an existing .env."""

import secrets
from pathlib import Path

root = Path(__file__).resolve().parents[1]
target = root / ".env"
if target.exists():
    raise SystemExit(".env already exists; keep or edit it explicitly")
text = (root / ".env.example").read_text()
text = text.replace("POSTGRES_PASSWORD=change_this_before_deployment", "POSTGRES_PASSWORD=" + secrets.token_hex(24))
text = text.replace("API_TOKEN=change_this_before_deployment", "API_TOKEN=" + secrets.token_hex(32))
target.write_text(text)
target.chmod(0o600)
print("Created .env with private password and API token")
