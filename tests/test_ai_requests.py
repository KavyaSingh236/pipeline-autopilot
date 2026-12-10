import asyncio
import json
import os
import unittest
from unittest.mock import patch
import _helpers  # noqa: F401
import ai_requests

run = asyncio.run


class Resp:
    def __init__(self, status, body=None, headers=None):
        self.status_code, self._b, self.headers = status, body, headers or {}
    def raise_for_status(self):
        if self.status_code >= 400: raise RuntimeError(self.status_code)
    def json(self): return self._b


def groq_ok(d): return Resp(200, {'choices': [{'message': {'content': json.dumps(d)}}]})
def gem_ok(d): return Resp(200, {'candidates': [{'content': {'parts': [{'text': json.dumps(d)}]}}]})


class ChatTests(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {'GROQ_API_KEY': 'g', 'GEMINI_API_KEY': 'm', 'AI_MIN_INTERVAL_SECONDS': '0'})
        self.env.start()
        ai_requests._blocked.update({k: 0. for k in ai_requests._blocked}); ai_requests._next.update({k: 0. for k in ai_requests._next})
        self.sleep = patch('ai_requests.asyncio.sleep', return_value=None); self.sleep.start()
    def tearDown(self): self.env.stop(); self.sleep.stop()

    def test_no_client(self):
        self.assertEqual(run(ai_requests.chat(None, 's', 'u')), (None, None))

    def test_success(self):
        async def fake(c, p, *a): return groq_ok({'a': 1})
        with patch('ai_requests._call', fake):
            out, model = run(ai_requests.chat(object(), 's', 'u'))
        self.assertEqual(out, {'a': 1}); self.assertTrue(model.startswith('groq/'))

    def test_429_falls_back_to_other_provider(self):
        async def fake(c, p, *a): return Resp(429, headers={'retry-after': '30'}) if p == 'groq' else gem_ok({'b': 2})
        with patch('ai_requests._call', fake):
            out, model = run(ai_requests.chat(object(), 's', 'u'))
        self.assertEqual(out, {'b': 2}); self.assertTrue(model.startswith('gemini/'))
        self.assertGreater(ai_requests._blocked['groq'], 0)

    def test_transient_error_retries_once(self):
        calls = []
        async def fake(c, p, *a):
            calls.append(p)
            return Resp(503) if len(calls) == 1 else groq_ok({'ok': True})
        with patch('ai_requests._call', fake):
            out, _ = run(ai_requests.chat(object(), 's', 'u'))
        self.assertEqual(out, {'ok': True}); self.assertEqual(calls, ['groq', 'groq'])

    def test_both_down_returns_none(self):
        async def fake(c, p, *a): return Resp(500)
        with patch('ai_requests._call', fake):
            self.assertEqual(run(ai_requests.chat(object(), 's', 'u')), (None, None))

    def test_retry_delay_parsing(self):
        self.assertEqual(ai_requests._reset_seconds({'x-ratelimit-reset-requests': '2m30s'}), 150.)
        self.assertEqual(ai_requests.retry_delay('12'), 12.)
        self.assertEqual(ai_requests.retry_delay(None, 7.), 7.)

    def test_groq_failed_generation_is_salvaged(self):
        async def fake(c, p, *a):
            return Resp(400, {'error': {'code': 'json_validate_failed', 'failed_generation': json.dumps({'ok': 1})}})
        with patch('ai_requests._call', fake):
            out, model = run(ai_requests.chat(object(), 's', 'u'))
        self.assertEqual(out, {'ok': 1})


if __name__ == '__main__':
    unittest.main()
