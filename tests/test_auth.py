import os
import time
import unittest
import _helpers  # noqa: F401

os.environ.setdefault("DATABASE_URL", "postgresql://x@localhost/x")
import auth
import custom_source
import settings_store


class AuthTests(unittest.TestCase):
    def setUp(self):
        os.environ.update(ADMIN_EMAIL="Admin@Example.com", ADMIN_PASSWORD="pw-123", AUTH_SECRET="unit-secret", SETTINGS_PASSCODE="company")
        auth._fails.clear()

    def test_credentials_are_checked_case_insensitively_on_email_only(self):
        self.assertTrue(auth.check_credentials(" admin@example.com ", "pw-123"))
        self.assertFalse(auth.check_credentials("admin@example.com", "PW-123"))
        self.assertFalse(auth.check_credentials("other@example.com", "pw-123"))

    def test_not_configured_means_nobody_can_sign_in(self):
        os.environ["ADMIN_PASSWORD"] = ""
        self.assertFalse(auth.configured())
        self.assertFalse(auth.check_credentials("admin@example.com", ""))

    def test_token_roundtrip_expiry_and_tampering(self):
        t = auth.make_token("admin@example.com")
        self.assertEqual(auth.verify_token(t), "admin@example.com")
        self.assertIsNone(auth.verify_token(t[:-3] + "xxx"))
        self.assertIsNone(auth.verify_token(""))
        self.assertIsNone(auth.verify_token("a.b.c"))
        self.assertIsNone(auth.verify_token(t, now=time.time() + auth.TOKEN_SECONDS + 5))
        os.environ["AUTH_SECRET"] = "different"
        self.assertIsNone(auth.verify_token(t))  # signed with another secret

    def test_rate_limit_locks_after_five_failures_and_expires(self):
        for _ in range(5):
            self.assertFalse(auth.locked("k"))
            auth.record_failure("k")
        self.assertTrue(auth.locked("k"))
        self.assertFalse(auth.locked("k", now=time.time() + 601))
        auth.clear_failures("k")
        self.assertFalse(auth.locked("k"))

    def test_company_password(self):
        self.assertTrue(auth.check_passcode("company"))
        self.assertFalse(auth.check_passcode("Company"))
        os.environ["SETTINGS_PASSCODE"] = ""
        self.assertFalse(auth.check_passcode(""))  # unset means nobody can change the database


class SettingsSafetyTests(unittest.TestCase):
    def setUp(self):
        os.environ["AUTH_SECRET"] = "unit-secret"
        os.environ.pop("SETTINGS_SECRET", None)

    def test_connection_string_roundtrips_encrypted(self):
        url = "postgresql://user:p%40ss@db.example.com/shop"
        enc = settings_store.encrypt(url)
        self.assertNotIn("p%40ss", enc)
        self.assertNotIn("db.example.com", enc)
        self.assertEqual(settings_store.decrypt(enc), url)

    def test_wrong_key_cannot_decrypt(self):
        enc = settings_store.encrypt("postgresql://u:p@h/d")
        os.environ["AUTH_SECRET"] = "another"
        self.assertIsNone(settings_store.decrypt(enc))

    def test_refuses_to_encrypt_without_a_secret(self):
        os.environ.pop("AUTH_SECRET")
        with self.assertRaises(RuntimeError):
            settings_store.encrypt("x")

    def test_public_status_never_contains_the_password(self):
        settings_store._state.update(mode="custom", url="postgresql://bob:topsecret@h.example.com:6543/shop", schema="public", table="orders")
        try:
            text = str(settings_store.public_status())
            self.assertNotIn("topsecret", text)
            self.assertIn("h.example.com", text)
        finally:
            settings_store._state.update(mode="trends", url=None, schema=None, table=None)

    def test_url_validation(self):
        for bad in ("mysql://u:p@h/d", "postgresql:///d", "postgresql://u:p@169.254.169.254/d", "postgresql://u:p@metadata.google.internal/d", ""):
            with self.assertRaises(custom_source.SourceError):
                custom_source.validate_url(bad)
        self.assertTrue(custom_source.validate_url("postgres://u:p@ep-1.neon.tech/db?sslmode=require"))


if __name__ == "__main__":
    unittest.main()
