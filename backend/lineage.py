"""Read model lineage from a dbt manifest, or the bundled model definitions."""
import json
import re
from pathlib import Path


def lineage(root=None):
    root = Path(root) if root else Path(__file__).resolve().parents[1] / 'analytics'
    manifest = root / 'target' / 'manifest.json'
    if manifest.is_file():
        data = json.loads(manifest.read_text(encoding='utf-8'))
        return {'origin':'dbt_manifest','models': {n['name']: n.get('depends_on', {}).get('nodes', []) for n in data['nodes'].values() if n['resource_type']=='model'}}
    models = {}
    for path in sorted((root / 'models').glob('*.sql')):
        sql = path.read_text(encoding='utf-8')
        models[path.stem] = {'dependencies': re.findall(r"ref\('([^']+)'\)", sql) + ['.'.join(x) for x in re.findall(r"source\('([^']+)'\s*,\s*'([^']+)'\)", sql)], 'transformation':sql.strip()}
    return {'origin':'dbt_model_definitions','models':models}
