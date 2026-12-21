"""Package source and cached public data for a single manual Volume upload."""
from pathlib import Path
import zipfile
from nordic_pipeline.config import data_dir

repo=Path(__file__).resolve().parents[1]
root=data_dir()
files=sorted((root/'raw').glob('*/*/*.json'))
if not files:
    raise SystemExit('Run nordic fetch first.')
target=root/'databricks-input.zip'
with zipfile.ZipFile(target,'w',compression=zipfile.ZIP_DEFLATED) as archive:
    for path in files:
        archive.write(path,Path('raw')/path.relative_to(root/'raw'))
    for path in sorted((repo/'src/nordic_pipeline').glob('*.py')):
        archive.write(path,path.relative_to(repo))
print(f'{target}: {len(files)} raw files and project source')
