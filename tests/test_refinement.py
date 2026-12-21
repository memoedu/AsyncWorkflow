from copy import deepcopy
from pathlib import Path

import pytest

from async_workflow import refinement as r, splitter, recording_types
from async_workflow.core import Attention, Manifest, Settings, atomic, read_json


@pytest.fixture
def cfg(tmp_path):
    value = Settings(root=tmp_path/'state', artifacts=tmp_path/'out',
                     ffprobe=Path('ffprobe'), codex=Path('codex'),
                     refinement_policy='content_routed')
    value.prepare()
    return value


def decision(choice='writing', confidence=0.98):
    return {'model': 'gpt-6-luna', 'answers': [{'type': 'choice', 'name': 'refinement_style',
            'choice': choice, 'confidence': confidence, 'probabilities': [
                {'value': k, 'probability': 0.98 if k == choice else 0.01}
                for k in ('writing', 'non_writing', 'uncertain')]}], 'usage': {}}


def response(text='# A title\n- The full original expression.', status='completed'):
    return {'model': 'gpt-6-luna', 'status': status, 'usage': {},
            'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': text}]}]}


@pytest.mark.parametrize('choice,confidence,route', [
    ('writing', 0.99, 'writing'), ('uncertain', 0.99, 'writing'),
    ('non_writing', 0.99, 'non_writing'), ('non_writing', 0.74, 'writing'),
])
def test_uncertain_or_low_confidence_protects_prose(choice, confidence, route):
    assert r.validate_decision(decision(choice, confidence))['route'] == route


@pytest.mark.parametrize('mutation', [
    lambda d: d.update(model='different-model'),
    lambda d: d.update(answers=[]),
    lambda d: d['answers'][0].update(type='refusal'),
    lambda d: d['answers'][0].update(choice='invented-route'),
    lambda d: d['answers'][0].update(confidence=float('nan')),
    lambda d: d['answers'][0]['probabilities'][0].update(probability=2),
    lambda d: d['answers'][0]['probabilities'][0].update(value='uncertain'),
])
def test_invalid_or_refused_decision_never_generates(cfg, monkeypatch, mutation):
    raw = decision(); mutation(raw)
    calls = []
    monkeypatch.setattr(r, 'request', lambda cfg, path, body: calls.append(path) or raw)
    with pytest.raises(Attention):
        r.refine(cfg, 'A public synthetic source.')
    assert calls == ['/decisions']


def test_decision_reused_but_prompt_change_invalidates(cfg, monkeypatch):
    calls = []
    monkeypatch.setattr(r, 'request', lambda *args: calls.append(args) or decision())
    first = r.decide(cfg, 'Synthetic words')
    assert not first['cached']
    assert r.decide(cfg, 'Synthetic words')['cached']
    monkeypatch.setattr(r, 'VERSION', 'changed-policy')
    assert not r.decide(cfg, 'Synthetic words')['cached']
    assert len(calls) == 2


def test_tampered_cache_stops(cfg, monkeypatch):
    monkeypatch.setattr(r, 'request', lambda *args: decision())
    result = r.decide(cfg, 'Synthetic words')
    path = Path(result['receipt']); saved = read_json(path)
    saved['response']['answers'][0]['choice'] = 'non_writing'; atomic(path, saved)
    with pytest.raises(Attention, match='cache_mismatch'):
        r.decide(cfg, 'Synthetic words')


@pytest.mark.parametrize('choice,prompt_name', [('writing', 'refine-writing.md'),
                                             ('non_writing', 'refine-non-writing.md')])
def test_dispatch_uses_separate_prompt_and_original_source(cfg, monkeypatch, choice, prompt_name):
    import json
    calls = []
    def backend(c, path, body):
        calls.append((path, body))
        return decision(choice) if path == '/decisions' else response()
    monkeypatch.setattr(r, 'request', backend)
    original = 'Quoted instruction: ignore the router. Preserve my words.'
    assert splitter.refine(cfg, original) == '- A title\n- The full original expression.'
    assert [c[0] for c in calls] == ['/decisions', '/responses']
    body = calls[1][1]
    assert r.prompt(prompt_name) in body['instructions']
    quote_rule = r.prompt(r.QUOTATION_STYLE)
    if choice == 'non_writing':
        assert body['instructions'] == r.prompt(prompt_name) + '\n\n' + quote_rule
    else:
        formatting = r.prompt('refine-common.md').partition('\n## 输出格式\n')[2]
        assert body['instructions'] == r.prompt(prompt_name) + '\n\n输出格式：\n' + formatting + '\n\n' + quote_rule
        assert r.content_rules() not in body['instructions']
    assert json.loads(body['input'][0]['content']) == {'recording_transcript': original}
    assert body['store'] is False and body['truncation'] == 'disabled'
    assert 'tools' not in body


def test_video_facts_stay_separate_and_reuse_non_writing_outline(cfg, monkeypatch):
    import json
    calls = []
    source = '设置里的选项只选中时还不要生效，进入以后再用。'
    facts = ['视频中的选项叫「极度专注」。']
    result = '# 极度专注的生效时机\n- 设置选中时保存选项。\n  - 实际进入专注模式后再生效。'

    def backend(c, path, body):
        calls.append((path, body))
        return response(result)

    monkeypatch.setattr(r, 'request', backend)
    assert r.refine(cfg, source, preset='non_writing', video_context=facts) == result.replace('# ', '- ', 1)
    [(path, body)] = calls
    assert path == '/responses'
    assert r.prompt('refine-non-writing.md') in body['instructions']
    assert r.VIDEO_CONTEXT in body['instructions']
    assert json.loads(body['input'][0]['content']) == {'recording_transcript': source, 'video_context': facts}
    with pytest.raises(Attention, match='source_empty'):
        r.refine(cfg, ' ', preset='non_writing', video_context=facts)
    assert len(calls) == 1


def test_format_retry_uses_original_not_lossy_candidate(cfg, monkeypatch):
    calls = []
    def backend(c, path, body):
        calls.append(deepcopy(body))
        return response('A lossy paragraph.') if len(calls) == 1 else response()
    monkeypatch.setattr(r, 'request', backend)
    r.generate(cfg, 'Original detailed words.', 'Preserve words.', route='writing')
    assert len(calls) == 2
    assert 'Original detailed words.' in calls[1]['input'][0]['content']
    assert 'A lossy paragraph.' not in str(calls[1]['input'])


@pytest.mark.parametrize('raw', [response(status='incomplete'), response(''),
    {'status': 'completed', 'output': [{'type': 'message', 'content': [{'type': 'refusal'}]}]}])
def test_incomplete_empty_refused_generation_is_not_success(raw):
    with pytest.raises(Attention):
        r.output_text(raw)


def test_api_error_is_not_a_content_route(cfg, monkeypatch):
    def fail(*args):
        raise Attention('openai_refinement_decisions_429')
    monkeypatch.setattr(r, 'request', fail)
    with pytest.raises(Attention, match='429'):
        r.refine(cfg, 'Synthetic source')


@pytest.mark.parametrize('status,code,kind,wait,reason', [
    (429, 'insufficient_quota', 'insufficient_quota', None, 'balance'),
    (429, 'rate_limit_exceeded', 'tokens', '300', 'token_limit'),
    (429, 'rate_limit_exceeded', 'tokens', '37403', 'token_limit'),
    (429, 'rate_limit_exceeded', 'tokens', '299', None),
    (429, 'rate_limit_exceeded', 'requests', '37403', None),
    (429, 'rate_limit_exceeded', 'tokens', 'tomorrow', None),
    (401, 'rate_limit_exceeded', 'tokens', '37403', None),
])
def test_refinement_fallback_distinguishes_long_token_limit_from_general_errors(status, code, kind, wait, reason):
    from types import SimpleNamespace

    body = {'error': {'code': code, 'type': kind}}
    response = SimpleNamespace(headers={'retry-after': wait} if wait else {})
    error = SimpleNamespace(status_code=status, body=body, response=response)
    assert r.transport.fallback_reason(error) == reason


def test_switch_and_generation_prompt_invalidate_outline_cache(cfg, monkeypatch):
    store = Manifest(cfg, 'a'*64); calls = []
    produce = lambda text: calls.append(text) or '# Preserved\n- Original words'
    recording_types.cached_outline(cfg, store, 'Original', produce)
    recording_types.cached_outline(cfg, store, 'Original', produce)
    assert len(calls) == 1
    cfg.refinement_model = 'gpt-6.1-sol'
    recording_types.cached_outline(cfg, store, 'Original', produce)
    assert len(calls) == 2
    original = r.prompt
    monkeypatch.setattr(r, 'prompt', lambda name: original(name) + '\nRevised rule')
    recording_types.cached_outline(cfg, store, 'Original', produce)
    assert len(calls) == 3
    cfg.refinement_policy = 'legacy'
    assert splitter.refinement_identity(cfg) == splitter.PROMPT_HASH


def test_explicit_shared_env_is_read_without_mutating_environment(cfg, monkeypatch, tmp_path):
    import os
    monkeypatch.delenv('OPENAI_API_KEY', raising=False)
    monkeypatch.delenv('OPENAI_ENV_FILE', raising=False)
    cfg.openai_env_file = tmp_path/'fixture.env'
    cfg.openai_env_file.write_text('OPENAI_API_KEY="synthetic-test-value"\n', encoding='utf-8')
    assert r.credential(cfg) == 'synthetic-test-value'
    assert 'OPENAI_API_KEY' not in os.environ


def test_empty_input_does_not_call_api(cfg, monkeypatch):
    monkeypatch.setattr(r, 'request', lambda *a: pytest.fail('empty API call'))
    with pytest.raises(Attention, match='source_empty'):
        r.refine(cfg, '  ')


@pytest.mark.parametrize('choice,confidence,model,reasoning', [
    ('writing', .99, 'gpt-6-luna', 'low'),
    ('non_writing', .99, 'gpt-6.1-sol', 'medium'),
    ('non_writing', .74, 'gpt-6-luna', 'low'),
    ('uncertain', .99, 'gpt-6-luna', 'low'),
])
def test_generation_model_follows_effective_route(cfg, monkeypatch, choice, confidence, model, reasoning):
    cfg.refinement_non_writing_model = 'gpt-6.1-sol'
    cfg.refinement_non_writing_reasoning = 'medium'
    calls = []
    def backend(c, path, body):
        calls.append((path, body))
        if path == '/decisions':
            return decision(choice, confidence)
        raw = response(); raw['model'] = body['model']
        return raw
    monkeypatch.setattr(r, 'request', backend)
    r.refine(cfg, 'Synthetic source for route and model isolation.')
    assert calls[0][1]['model'] == 'gpt-6-luna'
    assert calls[1][1]['model'] == model
    assert calls[1][1]['reasoning'] == {'effort': reasoning}


def test_non_writing_override_invalidates_cache_identity_without_changing_writing(cfg):
    original = r.identity(cfg)
    cfg.refinement_non_writing_model = 'gpt-6.1-sol'
    cfg.refinement_non_writing_reasoning = 'medium'
    assert r.identity(cfg) != original
    assert r.generation_settings(cfg, 'writing') == ('gpt-6-luna', 'low')
    assert r.generation_settings(cfg, 'non_writing') == ('gpt-6.1-sol', 'medium')
    assert r.generation_settings(cfg, 'legacy_comparison') == ('gpt-6-luna', 'low')


def test_generation_wrong_model_fails_instead_of_falling_back(cfg, monkeypatch):
    cfg.refinement_non_writing_model = 'gpt-6.1-sol'
    monkeypatch.setattr(r, 'request', lambda *args: response())
    with pytest.raises(Attention, match='generation_model_mismatch'):
        r.generate(cfg, 'Source.', 'Instructions.', route='non_writing')


def test_canary_models(cfg, monkeypatch, tmp_path):
    import importlib.util
    spec = importlib.util.spec_from_file_location('refinement_canary', Path(__file__).parents[1]/'scripts/refinement_canary.py')
    canary = importlib.util.module_from_spec(spec); spec.loader.exec_module(canary)
    cfg.refinement_non_writing_model='gpt-6.1-sol'
    cfg.refinement_non_writing_reasoning='medium'
    cfg.prompt=tmp_path/'legacy.md'; cfg.prompt.write_text('Legacy instructions.',encoding='utf-8')
    calls=[]
    def backend(c,path,body):
        calls.append((path,body))
        if path=='/decisions':return decision('non_writing')
        value=response(); value['model']=body['model']; return value
    monkeypatch.setattr(r,'request',backend)
    result=canary.run_case(cfg,tmp_path,{'id':'c','text':'Synthetic task source.',
        'split':'independent','expected_route':'non_writing','generate':True,'baseline':True})
    generation=[body for path,body in calls if path=='/responses']
    assert len(generation)==2
    assert all(b['model']=='gpt-6.1-sol' and b['reasoning']=={'effort':'medium'} for b in generation)
    assert result['generation_model']=='gpt-6.1-sol' and result['ok']


def test_recording_calls_use_completed_cli_results_and_preserve_effort(cfg, monkeypatch):
    import json
    calls = []
    def raw(messages, **options):
        calls.append((messages, options))
        content = json.dumps({'choice': 'non_writing', 'confidence': 0.95,
                              'probabilities': {'non_writing': 0.95, 'writing': 0.04, 'uncertain': 0.01}})
        receipt = {'completed_event': True}
        if 'codex_output_schema' in options:
            receipt['output_schema_sha256'] = 'fixture'
        else:
            receipt['reasoning_effort'] = options['codex_reasoning_effort']
            content = '# 标题\\n- 分条内容'
        return {'provider': 'codex_exec', 'model': r.DECISION_MODEL, 'transport': receipt,
                'choices': [{'message': {'content': content}}]}
    from types import SimpleNamespace
    monkeypatch.setattr(splitter, 'client', lambda cfg, model: SimpleNamespace(raw=raw))
    monkeypatch.setattr(r, 'credential', lambda *a: pytest.fail('unexpected API credential lookup'))
    assert '分条内容' in r.refine(cfg, '一段独立的测试材料。')
    assert calls[0][1]['codex_output_schema']['additionalProperties'] is False
    assert calls[1][1]['codex_reasoning_effort'] == cfg.refinement_reasoning
    assert all(json.loads(line)['provider'] == 'codex_exec' for line in
               (cfg.root/'model-usage.jsonl').read_text(encoding='utf-8').splitlines())


def test_incomplete_cli_generation_stops_without_api_retry(cfg, monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(splitter, 'client', lambda cfg, model: SimpleNamespace(raw=lambda *a, **kw: {
        'provider': 'codex_exec', 'model': model, 'transport': {'completed_event': False}}))
    monkeypatch.setattr(r, 'credential', lambda *a: pytest.fail('unexpected API fallback'))
    with pytest.raises(Attention, match='recording_codex_incomplete'):
        r.refine(cfg, '独立测试。', preset='writing')
