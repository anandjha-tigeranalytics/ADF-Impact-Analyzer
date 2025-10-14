# snippet to extract pipelines from ARM template to pipeline/*.json
import json, os
from pathlib import Path

def extract_pipelines_from_arm(arm_file, out_dir):
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    data = json.loads(Path(arm_file).read_text(encoding='utf8'))
    resources = data.get('resources', [])
    for res in resources:
        if res.get('type', '').endswith('/pipelines') or res.get('type', '').lower().endswith('pipelines'):
            name = res.get('name') or res.get('properties', {}).get('name') or 'pipeline'
            # some ARM templates embed pipeline JSON under properties.content
            pipeline_json = res.get('properties') or res.get('properties', {}).get('properties') or res
            # write to file
            file_path = out_dir / f"{name}.json"
            file_path.write_text(json.dumps(pipeline_json, indent=2), encoding='utf8')
            print('Wrote', file_path)
