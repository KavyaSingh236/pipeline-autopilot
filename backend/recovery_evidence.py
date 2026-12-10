"""Read-only source reconciliation using exact multiset comparison.
No generated SQL, external access, or repair decisions.
"""
import json
from collections import Counter, defaultdict


def _key(row):
    return json.dumps(row, sort_keys=True, allow_nan=False)


def reconcile(source, suspect):
    expected = Counter(map(_key, source))
    remaining = expected.copy()
    unexpected = []
    for i, row in enumerate(suspect):
        key = _key(row)
        if remaining[key]:
            remaining[key] -= 1
        else:
            unexpected.append({'index': i, 'row': row})
    missing = [json.loads(k) for k in remaining.elements()]
    by_id = defaultdict(list)
    for row in missing:
        by_id[_key(row.get('id'))].append(row)
    differences = []
    for item in unexpected:
        row = item['row']
        matches = by_id[_key(row.get('id'))]
        if len(matches) == 1:
            ref = matches[0]
            differences.append({'index': item['index'], 'fields': {
                k: {'actual': row.get(k), 'source': ref.get(k),
                    'actual_present': k in row, 'source_present': k in ref}
                for k in sorted(row.keys() | ref.keys())
                if k not in row or k not in ref or _key(row[k]) != _key(ref[k])}})
    # Candidate matches are evidence, not repair instructions. Ignore identity
    # when comparing remaining fields so corrupted identifiers can be investigated.
    candidates = []
    for item in unexpected:
        row = item['row']
        scored = []
        for j, ref in enumerate(missing):
            shared = [k for k in row.keys() & ref.keys() if k != 'id']
            matches = sum(_key(row[k]) == _key(ref[k]) for k in shared)
            if matches:
                scored.append((matches, j))
        scored.sort(key=lambda x: (-x[0], x[1]))
        if scored:
            best = scored[0][0]
            candidates.append({'index': item['index'], 'matching_fields': best,
                               'missing_record_indices': [j for score,j in scored if score == best]})
    return {'candidate_matches': candidates, 'missing_source_records': missing, 'unexpected_records': unexpected,
            'same_id_field_differences': differences}
