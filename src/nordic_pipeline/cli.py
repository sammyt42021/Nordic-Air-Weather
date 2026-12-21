"""Run with `nordic --help`; no credentials required for public sample data."""
import argparse
import csv
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
from .config import BOUNDS, CITIES, data_dir
from .ingest import ingest
from .transform import bronze_records, silver_records, daily_records
from .storage import save_gold, COLUMNS, INTEGER_COLUMNS


def write_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w') as stream:
        for row in rows:
            stream.write(json.dumps(row,allow_nan=False)+'\n')


def build(root):
    bronze, coverage = bronze_records(root/'raw')
    silver = silver_records(bronze,coverage)
    gold = daily_records(silver)
    write_jsonl(root/'bronze'/'records.jsonl',bronze)
    write_jsonl(root/'bronze'/'coverage.jsonl',[dict(city=c,timestamp=t) for c,t in coverage])
    write_jsonl(root/'silver'/'hourly.jsonl',silver)
    write_jsonl(root/'gold'/'daily.jsonl',gold)
    provenance = dict(engine='local-reference',built_at=datetime.now(timezone.utc).isoformat(),
                      raw_files=len(list((root/'raw').glob('*/*/*.json'))),hourly_rows=len(silver),daily_rows=len(gold),
                      weather_model='ERA5',air_domain='CAMS Europe',timezone='UTC')
    save_gold(gold,root/'gold.sqlite',provenance)
    (root/'run-summary.json').write_text(json.dumps(provenance,indent=2))
    return provenance


def import_gold(path, root):
    from .config import validate_range
    with Path(path).open(newline='') as stream:
        reader = csv.DictReader(stream)
        if set(reader.fieldnames or []) != set(COLUMNS):
            raise ValueError('CSV columns do not match the Gold contract.')
        rows=[]
        keys=set()
        for item in reader:
            row={c:item[c] if c in ('city','date') else None if item[c] in ('','null','NULL') else int(item[c]) if c in INTEGER_COLUMNS else float(item[c]) for c in COLUMNS}
            if row['city'] not in CITIES:
                raise ValueError('CSV includes an unsupported city.')
            day=date.fromisoformat(row['date'])
            validate_range(day,day)
            if row['expected_hours'] != 24:
                raise ValueError('Gold must contain whole UTC days.')
            for col in ['weather_hours','air_hours','matched_hours']+[f'{k}_valid_hours' for k in BOUNDS]:
                if row[col] is None or not 0 <= row[col] <= 24:
                    raise ValueError(f'Invalid hourly count: {col}')
            for col in ['invalid_values','duplicate_rows_removed']:
                if row[col] is None or row[col] < 0:
                    raise ValueError(f'Invalid quality count: {col}')
            if any(isinstance(v,float) and not math.isfinite(v) for v in row.values()):
                raise ValueError('Gold values must be finite or empty.')
            key=(row['city'],row['date'])
            if key in keys:
                raise ValueError(f'Duplicate daily key: {key}')
            keys.add(key)
            rows.append(row)
    save_gold(rows,root/'gold.sqlite',dict(engine='databricks-export',imported_at=datetime.now(timezone.utc).isoformat(),source_file=Path(path).name))
    return dict(daily_rows=len(rows),engine='databricks-export')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    commands=parser.add_subparsers(dest='command',required=True)
    fetch=commands.add_parser('fetch',help='Fetch source responses in monthly batches, reusing cached files.')
    fetch.add_argument('--cities',nargs='+',choices=CITIES,default=['stockholm'])
    fetch.add_argument('--start',type=date.fromisoformat,default=date(2024,1,1))
    fetch.add_argument('--end',type=date.fromisoformat,default=date(2024,1,31))
    commands.add_parser('build',help='Build local Bronze/Silver/Gold reference and SQLite snapshot from all cached raw files.')
    imp=commands.add_parser('import-gold',help='Import the CSV exported by the Databricks notebook into SQLite.')
    imp.add_argument('csv_file',type=Path)
    args=parser.parse_args()
    root=data_dir()
    try:
        if args.command=='fetch':
            result={'files':len(ingest(root,args.cities,args.start,args.end))}
        elif args.command=='build':
            result=build(root)
        else:
            result=import_gold(args.csv_file,root)
        print(json.dumps(result,indent=2))
    except (ValueError, OSError) as error:
        parser.exit(1,f'Error: {error}\n')

if __name__=='__main__':
    main()
