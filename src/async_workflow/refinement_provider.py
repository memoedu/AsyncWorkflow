"""Availability-gated routing for the existing external refinement requests."""
import hashlib
import json
from pathlib import Path
from threading import Lock
from time import monotonic

from .auth import user_env

OPENAI = 'https://api.openai.com/v1'
DEEPSEEK = 'https://api.deepseek.com/v1'
QUOTA_CODES = {'credit_balance_exhausted', 'insufficient_quota'}
LONG_TOKEN_WAIT_SECONDS = 300
MODELS = {'deepseek-flash', 'deepseek-v4-pro'}
_lock = Lock()
_accounts = {}


def deepseek_key(cfg):
    if not getattr(cfg, 'refinement_deepseek_fallback', True):
        return None
    value = user_env('DEEPSEEK_API_KEY').strip()
    if value:
        return value
    path = Path('C:/Users/fy/Documents/New project/DeepSeek API 配置.md')
    if path.is_file():
        for line in path.read_text(encoding='utf-8-sig').splitlines():
            key, sep, token = line.strip().removeprefix('export ').partition('=')
            if sep and key.strip() == 'DEEPSEEK_API_KEY':
                return token.strip().strip("\"'")
    return None


def pick_primary(primary_key, alternate):
    identity = hashlib.sha256(primary_key.encode()).digest()
    if not alternate:
        return True, identity
    with _lock:
        state = _accounts.get(identity)
        if state is None:
            return True, identity
        next_probe, probing = state
        if probing or monotonic() < next_probe:
            return False, identity
        _accounts[identity] = (next_probe, True)
        return True, identity


def record_primary(identity, *, success=False, exhausted=False):
    with _lock:
        state = _accounts.get(identity)
        if success:
            _accounts.pop(identity, None)
        elif exhausted or (state and state[1]):
            _accounts[identity] = (monotonic() + 900, False)


def credits_exhausted(error):
    if getattr(error, 'status_code', None) != 429:
        return False
    body = getattr(error, 'body', None)
    if isinstance(body, dict) and isinstance(body.get('error'), dict):
        body = body['error']
    code = getattr(error, 'code', None) or (body.get('code') or body.get('type') if isinstance(body, dict) else None)
    return isinstance(code, str) and code in QUOTA_CODES


def fallback_reason(error):
    if credits_exhausted(error):
        return 'balance'
    if getattr(error, 'status_code', None) != 429:
        return None
    body = getattr(error, 'body', None)
    if isinstance(body, dict) and isinstance(body.get('error'), dict):
        body = body['error']
    if not isinstance(body, dict) or body.get('code') != 'rate_limit_exceeded' or body.get('type') != 'tokens':
        return None
    response = getattr(error, 'response', None)
    wait = response.headers.get('retry-after', '') if response is not None else ''
    if wait.isascii() and wait.isdecimal() and len(wait) <= 10 and int(wait) >= LONG_TOKEN_WAIT_SECONDS:
        return 'token_limit'
    return None


def structured_decision(original):
    question = original['questions'][0]
    choices = [item['value'] for item in question['choices']]
    probability = {'type': 'number'}
    schema = {'type': 'object', 'additionalProperties': False,
              'required': ['choice', 'confidence', 'probabilities'],
              'properties': {'choice': {'type': 'string', 'enum': choices}, 'confidence': probability,
                             'probabilities': {'type': 'object', 'required': choices,
                                               'additionalProperties': False,
                                               'properties': dict.fromkeys(choices, probability)}}}
    return {'input': original['input'],
            'instructions': question['instructions'] + '\n' + json.dumps(question['choices'], ensure_ascii=False)
            + '\n输出选择、置信度和各选项概率。所有概率合计为 1。置信度须等于所选项概率。',
            'text': {'format': {'type': 'json_schema', 'name': 'refinement_style',
                                'strict': True, 'schema': schema}},
            'max_output_tokens': 2048, 'store': False}


def fallback_payload(endpoint, original):
    if endpoint == '/decisions':
        return {**structured_decision(original), 'model': 'deepseek-flash'}
    body = {key: value for key, value in original.items() if key not in ('reasoning', 'truncation')}
    if original.get('reasoning', {}).get('effort') == 'high':
        return {**body, 'model': 'deepseek-v4-pro', 'reasoning': {'effort': 'high'}}
    return {**body, 'model': 'deepseek-flash'}
