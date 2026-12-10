"""Process-local, bounded AI provider routing for the role agents.

Per provider: one retry with exponential backoff + jitter for transient failures,
quota (429) cooldowns that honour Retry-After / rate-limit reset headers, and
automatic fallback to the other provider. Never sleeps through a quota cooldown.
"""
import asyncio
import json
import os
import random
import time
from email.utils import parsedate_to_datetime

import structlog

log = structlog.get_logger(__name__)
_lock = asyncio.Lock()
_next = {'groq': 0.0, 'gemini': 0.0}
_blocked = dict(_next)
MAX_COOLDOWN = 300.


def min_interval() -> float:
    try:
        return max(0., float(os.getenv('AI_MIN_INTERVAL_SECONDS', '4')))
    except ValueError:
        return 4.


def retry_delay(value, default=60.):
    """Parse Retry-After seconds or an HTTP date; clamp to a sane cooldown."""
    if value is None:
        return default
    try:
        return min(MAX_COOLDOWN, max(1., float(value)))
    except (ValueError, TypeError):
        try:
            return min(MAX_COOLDOWN, max(1., parsedate_to_datetime(value).timestamp() - time.time()))
        except (ValueError, TypeError, OverflowError):
            return default


def _reset_seconds(headers):
    """Groq style reset headers such as '2m59.56s' / '7.66s'."""
    raw = headers.get('retry-after') or headers.get('x-ratelimit-reset-requests') or headers.get('x-ratelimit-reset-tokens')
    if raw is None:
        return None
    parsed = retry_delay(raw, None)
    if parsed is not None:
        return parsed
    total, num = 0., ''
    for ch in str(raw):
        if ch.isdigit() or ch == '.':
            num += ch
        elif ch in 'hms' and num:
            total += float(num) * {'h': 3600, 'm': 60, 's': 1}[ch]
            num = ''
    return min(MAX_COOLDOWN, max(1., total)) if total else None


def _backoff(attempt: int) -> float:
    return min(8., 1.5 * 2 ** attempt) + random.uniform(0, .5)


async def _call(client, provider, key, model, system, user):
    if provider == 'groq':
        r = await client.post('https://api.groq.com/openai/v1/chat/completions', headers={'Authorization': 'Bearer ' + key},
                              json={'model': model, 'temperature': 0.3, 'response_format': {'type': 'json_object'},
                                    'messages': [{'role': 'system', 'content': system}, {'role': 'user', 'content': user}]}, timeout=40)
    else:
        r = await client.post(f'https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent', headers={'x-goog-api-key': key},
                              json={'systemInstruction': {'parts': [{'text': system}]}, 'contents': [{'parts': [{'text': user}]}],
                                    'generationConfig': {'responseMimeType': 'application/json'}}, timeout=40)
    return r


async def chat(client, system, user, preferred='groq'):
    """Returns (json_dict, 'provider/model') or (None, None); records why in the log, never raises."""
    if client is None:
        return None, None
    async with _lock:
        for provider in (preferred, 'gemini' if preferred == 'groq' else 'groq'):
            key = os.getenv('GROQ_API_KEY' if provider == 'groq' else 'GEMINI_API_KEY', '').strip()
            if not key or time.monotonic() < _blocked[provider]:
                continue
            model = os.getenv('GROQ_MODEL', 'llama-3.3-70b-versatile') if provider == 'groq' else os.getenv('GEMINI_MODEL', 'gemini-3.5-flash-lite')
            for attempt in range(2):
                await asyncio.sleep(max(0., _next[provider] - time.monotonic()))
                _next[provider] = time.monotonic() + min_interval()
                try:
                    r = await _call(client, provider, key, model, system, user)
                    if r.status_code == 429:
                        _blocked[provider] = time.monotonic() + (_reset_seconds(r.headers) or 60.)
                        log.warning('ai_provider_cooldown', provider=provider)
                        break  # quota: move to the other provider
                    if r.status_code == 400 and provider == 'groq':  # json_validate_failed: Groq returns what the model generated
                        try:
                            salvage = json.loads(r.json()['error']['failed_generation'])
                            if isinstance(salvage, dict):
                                log.info('role_ai_salvaged', provider=provider, model=model)
                                return salvage, f'{provider}/{model}'
                        except Exception:
                            pass
                        log.warning('role_ai_unavailable', provider=provider, error='json_validate_failed', status=400)
                        _blocked[provider] = time.monotonic() + 10.
                        break  # the same prompt will fail again: go straight to the other provider
                    if r.status_code in (500, 502, 503, 504):
                        raise ConnectionError(f'status {r.status_code}')
                    r.raise_for_status()
                    raw = r.json()['choices'][0]['message']['content'] if provider == 'groq' else r.json()['candidates'][0]['content']['parts'][0]['text']
                    out = json.loads(raw)
                    if isinstance(out, dict):
                        log.info('role_ai_success', provider=provider, model=model, attempt=attempt)
                        return out, f'{provider}/{model}'
                    raise ValueError('response was not a JSON object')
                except Exception as exc:  # transient: back off once, then give the provider a cooldown
                    resp = getattr(exc, 'response', None)
                    detail = {'status': resp.status_code, 'body': resp.text[:160]} if resp is not None else {}
                    log.warning('role_ai_unavailable', provider=provider, error=type(exc).__name__, attempt=attempt, **detail)
                    if attempt == 0:
                        await asyncio.sleep(_backoff(attempt))
                        continue
                    _blocked[provider] = time.monotonic() + 20.
        return None, None
