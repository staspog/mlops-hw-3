import os
import secrets
from pathlib import Path

path = Path(".env")
if not path.exists():
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
        for name in [
            "DB_PASSWORD",
            "DOMAIN_SECRET",
            "TRACE_TOKEN",
            *("TOKEN_" + user for user in ("ALICE", "ANTON", "OLGA", "BORIS")),
        ]:
            print(name + "=" + secrets.token_urlsafe(32), file=file)
        print("API_KEY=" + os.getenv("API_KEY", ""), file=file)
