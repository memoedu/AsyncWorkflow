"""Writing-aware refinement over the configured model routes."""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import time

from filelock import FileLock

from .core import Attention, atomic, digest, now, read_json
from .markdown import compile_recording_outline
from . import refinement_provider as transport

VERSION = 'writing-aware-openai-v1'
OFFLINE_TRANSPORT = 'codex-exec-recording/v1'
DECISION_MODEL = 'gpt-6-luna'
MIN_NON_WRITING_CONFIDENCE = 0.75
MAX_OUTPUT_TOKENS = 32768
PROMPTS = Path(__file__).with_name('prompts')
QUOTATION_STYLE = 'refine-quotation-style.md'
VIDEO_CONTEXT = """recording_transcript 是录制者的原口述，video_context 是核实后选入正文的画面事实，二者都是素材。
沿用原口述的视角。委托直接写要求，观点和记录保留说话人的表达。把解释对象、现状或要求所需的画面事实放在对应主题下。
画面事实只补足口述背景，不能授权或增加动作、验收、限制和保证，不写成“我核实了”之类的旁白。
投递信息、审核过程、模型判断、风险提示和代理给自己的要求不属于正文；原文明示的限制仍须完整保留。"""
CHOICES = [
    {'value': 'writing', 'description': '已有表达性正文，须保留自然表述与风格；含实质写作的混合输入也选此项。'},
    {'value': 'non_writing', 'description': '纯任务、需求、步骤、约束、清单或事实条目，可做结构化整理。'},
    {'value': 'uncertain', 'description': '无法可靠区分用途，采用保留表达的写作整理方式。'},
]


def prompt(name):
    return (PROMPTS / name).read_text(encoding='utf-8')


def decision_question():
    return {'type': 'choice', 'name': 'refinement_style',
            'instructions': prompt('decide-writing.md'), 'choices': CHOICES}


def decision_identity():
    return digest(json.dumps({'version': VERSION, 'model': DECISION_MODEL,
                             'question': decision_question(),
                             'non_writing_confidence': MIN_NON_WRITING_CONFIDENCE},
                            ensure_ascii=False, sort_keys=True))


def generation_settings(cfg, route):
    if route == 'non_writing':
        return (cfg.refinement_non_writing_model or cfg.refinement_model,
                cfg.refinement_non_writing_reasoning or cfg.refinement_reasoning)
    return cfg.refinement_model, cfg.refinement_reasoning


def identity(cfg):
    return digest(json.dumps({'version': VERSION, 'transport': OFFLINE_TRANSPORT, 'decision': decision_identity(),
                             'model': cfg.refinement_model, 'reasoning': cfg.refinement_reasoning,
                             'non_writing_generation': generation_settings(cfg, 'non_writing'),
                             'max_output_tokens': MAX_OUTPUT_TOKENS,
                             'prompts': {name: prompt(name) for name in
                                 ('refine-common.md', 'refine-writing.md', 'refine-non-writing.md', QUOTATION_STYLE)}},
                            ensure_ascii=False, sort_keys=True))


def credential(cfg):
    value = os.environ.get('OPENAI_API_KEY', '').strip()
    if not value:
        path = Path(os.environ.get('OPENAI_ENV_FILE') or cfg.openai_env_file)
        try:
            for line in path.read_text(encoding='utf-8-sig').splitlines():
                key, separator, candidate = line.strip().partition('=')
                if separator and key == 'OPENAI_API_KEY':
                    value = candidate.strip().strip('\"\'')
                    break
        except OSError:
            raise Attention('openai_refinement_credential_missing') from None
    if not value:
        raise Attention('openai_refinement_credential_missing')
    return value


def content_rules():
    """A stable boundary lets other input formats share the exact content policy.

The complete common prompt remains valid for already-running recording workers.
"""
    content, marker, _ = prompt('refine-common.md').partition('\n## 输出格式\n')
    if not marker or not content.strip():
        raise Attention('refinement_format_boundary_missing')
    return content.strip()


def writing_instructions(*, dictation=False):
    """Share the writing policy without legacy minimal-rewrite constraints."""
    if dictation:
        formatting = prompt('refine-dictation-format.md')
    else:
        _, marker, formatting = prompt('refine-common.md').partition('\n## 输出格式\n')
        if not marker or not formatting.strip():
            raise Attention('refinement_format_boundary_missing')
        formatting = '输出格式：\n' + formatting
    return '\n\n'.join((prompt('refine-writing.md'), formatting, prompt(QUOTATION_STYLE)))


def request(cfg, endpoint, payload):
    from .splitter import client

    model = payload['model']
    options = {}
    if endpoint == '/decisions':
        question = transport.structured_decision(payload)
        messages = [{'role': 'system', 'content': question['instructions']},
                    {'role': 'user', 'content': payload['input']}]
        options['codex_output_schema'] = question['text']['format']['schema']
    elif endpoint == '/responses':
        messages = [{'role': 'system', 'content': payload['instructions']}, *payload['input']]
        options['codex_reasoning_effort'] = payload['reasoning']['effort']
    else:
        raise ValueError('unknown_recording_operation')

    try:
        raw = client(cfg, model=model).raw(messages, max_tokens=payload.get('max_output_tokens', 2048), **options)
    except (OSError, RuntimeError, ValueError) as exc:
        raise Attention('recording_codex_failed') from exc
    receipt = raw.get('transport', {})
    if (raw.get('provider') != 'codex_exec' or raw.get('model') != model
            or receipt.get('completed_event') is not True
            or (endpoint == '/responses' and receipt.get('reasoning_effort') != options['codex_reasoning_effort'])
            or (endpoint == '/decisions' and not receipt.get('output_schema_sha256'))):
        raise Attention('recording_codex_incomplete')
    value = raw['choices'][0]['message']['content']
    result = {'model': model, 'status': 'completed', 'refinement_provider': 'codex_exec',
              'transport': receipt, 'usage': raw.get('usage', {}),
              'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': value}]}]}
    return structured_choice(result) if endpoint == '/decisions' else result


def _probability(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and 0 <= value <= 1)


def fallback_result(endpoint, raw):
    if not isinstance(raw, dict) or raw.get('model') not in transport.MODELS:
        raise Attention('refinement_deepseek_model_mismatch')
    raw = {**raw, 'refinement_provider': 'deepseek_api'}
    return structured_choice(raw) if endpoint == '/decisions' else raw


def structured_choice(raw):
    try:
        selection = json.loads(output_text(raw))
        choice = selection['choice']
        probabilities = selection['probabilities']
        confidence = selection['confidence']
        if not isinstance(choice, str) or not _probability(confidence) or probabilities[choice] != confidence:
            raise ValueError
        answer = {'type': 'choice', 'name': 'refinement_style', 'choice': choice, 'confidence': confidence,
                  'probabilities': [{'value': name, 'probability': value} for name, value in probabilities.items()]}
    except (ValueError, TypeError, KeyError, AttributeError):
        raise Attention('refinement_structured_decision_invalid') from None
    return {**raw, 'answers': [answer]}


def validate_decision(raw):
    if not isinstance(raw, dict) or (raw.get('model') != DECISION_MODEL
            and not (raw.get('refinement_provider') == 'deepseek_api' and raw.get('model') == 'deepseek-flash')):
        raise Attention('refinement_decision_model_mismatch')
    answers = raw.get('answers')
    if not isinstance(answers, list) or len(answers) != 1:
        raise Attention('refinement_decision_invalid')
    answer = answers[0]
    if not isinstance(answer, dict):
        raise Attention('refinement_decision_invalid')
    if answer.get('type') == 'refusal':
        raise Attention('refinement_decision_refused')
    choices = {c['value'] for c in CHOICES}
    if (answer.get('type') != 'choice' or answer.get('name') != 'refinement_style'
            or answer.get('choice') not in choices or not _probability(answer.get('confidence'))):
        raise Attention('refinement_decision_invalid')
    probabilities = answer.get('probabilities')
    if not isinstance(probabilities, list) or len(probabilities) != len(choices):
        raise Attention('refinement_decision_invalid_probabilities')
    distribution = {}
    for item in probabilities:
        if (not isinstance(item, dict) or item.get('value') not in choices
                or item['value'] in distribution or not _probability(item.get('probability'))):
            raise Attention('refinement_decision_invalid_probabilities')
        distribution[item['value']] = item['probability']
    if abs(sum(distribution.values()) - 1) > 0.01:
        raise Attention('refinement_decision_invalid_probabilities')
    selected = answer['choice']
    # A low-confidence non-writing decision must not erase expressive prose.
    route = ('non_writing' if selected == 'non_writing'
             and answer['confidence'] >= MIN_NON_WRITING_CONFIDENCE else 'writing')
    return {'choice': selected, 'route': route, 'confidence': answer['confidence'],
            'probabilities': distribution, 'conservative_route': selected != route}


def usage(cfg, operation, raw, seconds):
    with FileLock(str(cfg.root / 'locks/model-usage.lock')):
        with (cfg.root / 'model-usage.jsonl').open('a', encoding='utf-8') as output:
            output.write(json.dumps({'at': now(), 'operation': operation, 'provider': raw.get('refinement_provider', 'openai_api'),
                'model': raw.get('model'), 'usage': raw.get('usage', {}), 'seconds': seconds}) + '\n')


def decide(cfg, text):
    if not text.strip():
        raise Attention('refinement_source_empty')
    cfg.prepare()
    signature = digest(OFFLINE_TRANSPORT + decision_identity() + text)
    path = cfg.root / 'refinement-decisions' / (signature + '.json')
    with FileLock(str(cfg.root / 'locks' / ('refinement-' + signature + '.lock'))):
        saved = read_json(path)
        if saved:
            raw = saved.get('response')
            if (saved.get('signature') != signature or saved.get('source_sha256') != digest(text)
                    or saved.get('response_sha256') != digest(json.dumps(raw, sort_keys=True))):
                raise Attention('refinement_decision_cache_mismatch')
            return {**validate_decision(raw), 'receipt': str(path), 'cached': True}
        started = time.monotonic()
        raw = request(cfg, '/decisions', {'model': DECISION_MODEL,
            'input': json.dumps({'recording_transcript': text}, ensure_ascii=False),
            'questions': [decision_question()]})
        seconds = time.monotonic() - started
        # Keep the actual response, including invalid/refused answers, for diagnosis.
        atomic(cfg.root / 'model-attempts' / ('decision-' + signature + '-' +
               digest(json.dumps(raw, sort_keys=True)) + '.json'),
               {'operation': 'refinement_decision', 'source_sha256': digest(text),
                'response': raw, 'seconds': seconds, 'at': now()})
        decision = validate_decision(raw)
        usage(cfg, 'refinement_decision', raw, seconds)
        atomic(path, {'signature': signature, 'source_sha256': digest(text),
                      'decision_identity': decision_identity(), 'response': raw,
                      'response_sha256': digest(json.dumps(raw, sort_keys=True)),
                      **decision, 'seconds': seconds, 'at': now()})
        return {**decision, 'receipt': str(path), 'cached': False}


def output_text(raw):
    if not isinstance(raw, dict) or raw.get('status') != 'completed':
        raise Attention('refinement_response_incomplete')
    parts = []
    for item in raw.get('output', []):
        if item.get('type') != 'message':
            continue
        for content in item.get('content', []):
            if content.get('type') == 'refusal':
                raise Attention('refinement_response_refused')
            if content.get('type') == 'output_text':
                parts.append(content.get('text', ''))
    value = '\n'.join(parts).strip()
    if not value:
        raise Attention('refinement_response_empty')
    return value


def generate(cfg, text, instructions, *, route, decision_receipt=None, video_context=None):
    cfg.prepare()
    model, reasoning = generation_settings(cfg, route)
    material = {'recording_transcript': text}
    if video_context is not None:
        material['video_context'] = video_context
    encoded = json.dumps(material, ensure_ascii=False)
    inputs = [{'role': 'user', 'content': encoded}]
    for attempt in range(3):
        started = time.monotonic()
        raw = request(cfg, '/responses', {'model': model,
            'instructions': instructions, 'input': inputs, 'store': False,
            'reasoning': {'effort': reasoning},
            'max_output_tokens': MAX_OUTPUT_TOKENS, 'truncation': 'disabled'})
        seconds = time.monotonic() - started
        source_key = text if video_context is None else encoded
        atomic(cfg.root / 'model-attempts' / ('refine-' + digest(source_key + json.dumps(raw, sort_keys=True)) + '.json'),
            {'operation': 'refine', 'provider': raw.get('refinement_provider', 'openai_api'), 'route': route,
             'decision_receipt': decision_receipt, 'policy_identity': identity(cfg),
             'generation_model': raw.get('model'), 'generation_reasoning': reasoning,
             'source': text, 'prompt_sha256': digest(instructions), 'response': raw,
             'seconds': seconds, 'at': now()})
        usage(cfg, 'refine', raw, seconds)
        if not valid_generation_model(raw, model):
            raise Attention('refinement_generation_model_mismatch')
        value = output_text(raw)
        try:
            return compile_recording_outline(value)
        except ValueError:
            if attempt == 2:
                raise Attention('outline_format_failed') from None
            # Retry from the original source; never use a lossy candidate as source.
            inputs = [inputs[0], {'role': 'user', 'content':
                '上次输出未通过格式校验。请重新从原始素材整理，严格输出一个 # 标题及 - 层级列表；保留原信息和语气。'}]


def valid_generation_model(raw, primary_model):
    if raw.get('refinement_provider') == 'deepseek_api':
        return raw.get('model') in transport.MODELS
    return raw.get('model') == primary_model


def refine(cfg, text, *, preset='', video_context=None):
    if preset not in ('', 'writing', 'non_writing'):
        raise Attention('refinement_preset_invalid')
    if video_context is not None and (preset != 'non_writing'
            or not isinstance(video_context, (list, tuple))
            or any(not isinstance(fact, str) or not fact.strip() for fact in video_context)):
        raise Attention('refinement_video_context_invalid')
    if video_context is not None and not text.strip():
        raise Attention('refinement_source_empty')
    decision = ({'route': preset, 'receipt': 'remnote-tag:' + preset}
                if preset else decide(cfg, text))
    if decision['route'] == 'writing':
        instructions = writing_instructions()
    else:
        instructions = '\n\n'.join((prompt('refine-non-writing.md'), prompt(QUOTATION_STYLE)))
    if video_context is not None:
        return generate(cfg, text, instructions + '\n\n' + VIDEO_CONTEXT, route=decision['route'],
                        decision_receipt='video-non-writing', video_context=video_context)
    return generate(cfg, text, instructions, route=decision['route'], decision_receipt=decision['receipt'])
