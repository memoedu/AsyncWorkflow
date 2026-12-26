"""Shared, deterministic exclusions loaded before recording destination classification."""
from __future__ import annotations
from dataclasses import dataclass
import json
from .core import Attention


@dataclass(frozen=True)
class Exclusions:
    kb_id: str = ''
    roots: tuple[tuple[str, tuple[str, ...]], ...] = ()

    @property
    def ids(self):
        return {rem_id for rem_id, _ in self.roots}

    def rpc_args(self):
        if not self.roots:
            return {}
        return {'excluded_root_ids': sorted(self.ids), 'exclusion_kb_id': self.kb_id}

    def blocks(self, rem_id=None, path=(), ancestors=()):
        if rem_id in self.ids or self.ids.intersection(ancestors):
            return True
        path = tuple(path or ())
        return any(path[:len(prefix)] == prefix for _, prefix in self.roots)

    def candidates(self, candidates):
        return [c for c in candidates if not self.blocks(c.get('id'),
                [*c.get('ancestors', []), c.get('title', '')], c.get('ancestor_ids', []))]

    def routes(self, routes):
        blocked = {r['key'] for r in routes if r.get('category', 'record') == 'record'
                   and r.get('host', 'local') != 'mac'
                   and self.blocks(r.get('remId') or r.get('templateNodeId'), r.get('path', []),
                                   r.get('ancestorIds', []))}
        while True:
            nested = {r['key'] for r in routes if r.get('parent') in blocked}
            if nested <= blocked:
                break
            blocked.update(nested)
        return [r for r in routes if r.get('key') not in blocked]

    def documents(self, documents):
        blocked = {d['id'] for d in documents if self.blocks(d['id'], d.get('path', []),
                                                           d.get('ancestor_ids', []))}
        while True:
            nested = {d['id'] for d in documents if d.get('parent_id') in blocked}
            if nested <= blocked:
                break
            blocked.update(nested)
        return [d for d in documents if d['id'] not in blocked]


def load(cfg):
    path = cfg.root.parent / 'RemNoteMCP' / 'classification-exclusions.json'
    if not path.exists():
        return Exclusions()
    try:
        value = json.loads(path.read_text(encoding='utf-8-sig'))
        if value['schemaVersion'] != 1 or not isinstance(value['knowledgeBaseId'], str) or not value['knowledgeBaseId']:
            raise ValueError('invalid policy identity')
        roots = []
        for item in value['excludedSubtrees']:
            rem_id, path_parts = item['remId'], item['path']
            if (not isinstance(rem_id, str) or not rem_id or not isinstance(path_parts, list)
                    or not path_parts or any(not isinstance(p, str) or not p.strip() for p in path_parts)):
                raise ValueError('invalid excluded subtree')
            roots.append((rem_id, tuple(path_parts)))
        if len({id for id, _ in roots}) != len(roots):
            raise ValueError('duplicate excluded subtree')
        return Exclusions(value['knowledgeBaseId'], tuple(roots))
    except (OSError, ValueError, TypeError, KeyError):
        raise Attention('classification_exclusions_invalid') from None


async def for_session(cfg, session, call):
    policy = load(cfg)
    if not policy.roots:
        return policy
    status = await call(session, 'status')
    if not status.get('connected') or not status.get('kb_id'):
        raise Attention('classification_exclusion_kb_unknown')
    return policy if status['kb_id'] == policy.kb_id else Exclusions()
