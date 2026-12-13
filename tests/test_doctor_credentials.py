"""Test the real doctor auth check with connection-local credential tables."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import psycopg
from argon2 import PasswordHasher

from brainlite.config import load_config
from brainlite.ops import doctor_report


class DoctorCredentials(unittest.IsolatedAsyncioTestCase):
    async def test_static_and_oauth_lifetimes(self) -> None:
        cfg = load_config()
        async with await psycopg.AsyncConnection.connect(cfg["db"]["dsn"]) as db:
            await db.execute("""
                CREATE TEMP TABLE api_tokens AS SELECT revoked_at FROM public.api_tokens WITH NO DATA;
                CREATE TEMP TABLE oauth_clients AS SELECT client_id, revoked_at FROM public.oauth_clients WITH NO DATA;
                CREATE TEMP TABLE oauth_tokens AS SELECT client_id, expires_at, revoked_at FROM public.oauth_tokens WITH NO DATA;
            """)
            async def status() -> str:
                report = await doctor_report(db, cfg, {"sources": cfg["sources"]["ids"], "full": True}, ["auth"], False)
                return report["checks"][0]["status"]

            with tempfile.TemporaryDirectory() as directory:
                conf = Path(directory) / "brainlite.toml"
                conf.touch()
                env = conf.with_name("brainlite.env")
                env.touch(mode=0o600)
                env.write_text("BRAINLITE_OWNER_PASSWORD_HASH=" + PasswordHasher().hash(os.urandom(32)) + "\n")
                with patch.dict(os.environ, BRAINLITE_CONFIG=str(conf)):
                    self.assertEqual(await status(), "fail")
                    await db.execute("INSERT INTO api_tokens VALUES (NULL)")
                    self.assertEqual(await status(), "ok")
                    await db.execute("UPDATE api_tokens SET revoked_at=now()")
                    await db.execute("INSERT INTO oauth_clients VALUES ('client',NULL)")
                    self.assertEqual(await status(), "fail")
                    await db.execute("INSERT INTO oauth_tokens VALUES ('client', now() + interval '1 hour', NULL)")
                    self.assertEqual(await status(), "ok")
                    await db.execute("UPDATE oauth_tokens SET expires_at=now()")
                    self.assertEqual(await status(), "fail")
                    await db.execute("UPDATE oauth_tokens SET expires_at=now()+interval '1 hour', revoked_at=now()")
                    self.assertEqual(await status(), "fail")
                    await db.execute("UPDATE oauth_tokens SET revoked_at=NULL")
                    await db.execute("UPDATE oauth_clients SET revoked_at=now()")
                    self.assertEqual(await status(), "fail")


if __name__ == "__main__":
    unittest.main()
