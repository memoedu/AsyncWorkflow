import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from async_workflow import classification_exclusions as ce, routing


class ClassificationExclusionTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.cfg = SimpleNamespace(root=root / 'AsyncWorkflow', template_id='template')
        self.file = root / 'RemNoteMCP' / 'classification-exclusions.json'
        self.file.parent.mkdir()
        self.write([{'remId': 'old', 'path': ['Outline', 'Archive']}])

    def write(self, entries):
        self.file.write_text(json.dumps({'schemaVersion': 1, 'knowledgeBaseId': 'kb',
            'excludedSubtrees': entries}), encoding='utf-8')

    def test_exclusion_by_id_path_and_descendant_key_remains_dynamic(self):
        routes = [
            {'key': 'archive', 'remId': 'old', 'path': ['Outline', 'Renamed']},
            {'key': 'child', 'parent': 'archive', 'path': ['Outline', 'Renamed', 'Child']},
            {'key': 'old-path', 'remId': 'former', 'path': ['Outline', 'Archive', 'Child']},
            {'key': 'new', 'remId': 'new', 'path': ['Outline', 'Current']},
            {'key': 'mac', 'remId': 'mac', 'path': ['Outline', 'Archive'], 'host': 'mac'},
        ]
        self.assertEqual([x['key'] for x in ce.load(self.cfg).routes(routes)], ['new', 'mac'])
        self.write([{'remId': 'old', 'path': ['Outline', 'Archive']}, {'remId': 'new', 'path': ['Outline', 'Current']}])
        self.assertEqual([x['key'] for x in ce.load(self.cfg).routes(routes)], ['mac'])

    def test_search_candidates_excluded_before_model_payload_and_wrong_kb_ignored(self):
        candidates = [
            {'id': 'renamed-child', 'title': 'Secret', 'ancestors': ['Renamed'], 'ancestor_ids': ['old']},
            {'id': 'legacy-child', 'title': 'Secret 2', 'ancestors': ['Outline', 'Archive']},
            {'id': 'good', 'title': 'Current', 'ancestors': []},
        ]
        calls = []
        async def call(session, method, **kwargs):
            if method == 'status': return {'connected': True, 'kb_id': 'kb'}
            calls.append(kwargs)
            return {'candidates': candidates}
        def ask(cfg, schema, prompt, payload, validator=lambda x: x):
            if schema is routing.Queries: return routing.Queries(queries=['topic'])
            self.assertEqual([c['id'] for c in payload['candidates']], ['good'])
            return validator(routing.DocumentChoice(ranked_ids=['good'], uncertainty='normal', reason='fixture'))
        with patch.object(routing, 'ask', side_effect=ask):
            result = asyncio.run(routing.choose_document(self.cfg, None, call, 'topic', 'text'))
        self.assertEqual(result['parent_id'], 'good')
        self.assertEqual(calls[0]['excluded_root_ids'], ['old'])
        self.assertEqual(calls[0]['exclusion_kb_id'], 'kb')
        async def other(session, method, **kwargs): return {'connected': True, 'kb_id': 'other'}
        self.assertEqual(asyncio.run(ce.for_session(self.cfg, None, other)).ids, set())

    def test_bad_present_config_blocks_classification(self):
        self.file.write_text('{broken', encoding='utf-8')
        with self.assertRaisesRegex(Exception, 'classification_exclusions_invalid'):
            ce.load(self.cfg)
