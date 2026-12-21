import csv
import json
import pytest
from test_pipeline import fixture_raw
from nordic_pipeline.cli import build, import_gold
from nordic_pipeline.storage import COLUMNS

@pytest.mark.parametrize('fault',['nonfinite','duplicate','negative_count'])
def test_bad_export_cannot_replace_existing_snapshot(tmp_path,fault):
    fixture_raw(tmp_path,'weather')
    fixture_raw(tmp_path,'air')
    build(tmp_path)
    original=(tmp_path/'gold.sqlite').read_bytes()
    rows=[json.loads(x) for x in (tmp_path/'gold/daily.jsonl').read_text().splitlines()]
    if fault=='nonfinite': rows[0]['temperature_mean_c']='nan'
    elif fault=='duplicate': rows.append(rows[0].copy())
    else: rows[0]['invalid_values']=-1
    export=tmp_path/'bad.csv'
    with export.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    with pytest.raises(ValueError): import_gold(export,tmp_path)
    assert (tmp_path/'gold.sqlite').read_bytes()==original
