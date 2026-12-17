"""Contrôle indépendant de PostgreSQL, utilisant les mêmes règles pures."""
from clean import process, references, read_csv_bytes
from datetime import date
from statistics import median
import json
from pathlib import Path
import argparse
p=argparse.ArgumentParser();p.add_argument('--data',type=Path,default=Path('/data'));p.add_argument('--as-of',default='2026-12-16')
a=p.parse_args()
m,f=references(a.data);state={};seen=set()
for file in sorted(a.data.glob('releves*.csv')):
    rows=read_csv_bytes(file.read_bytes())
    _,state,seen,c,r=process(rows,state,seen,m,f,date.fromisoformat(a.as_of))
    print(json.dumps(dict(fichier=file.name,lues=len(rows),**c,rejets=r,valides_cumules=len(state)),ensure_ascii=False))
for month in (10,11,12):
    prices=[r['prix_reference'] for r in state.values() if r['produit']=='Maïs' and r['mois']==month and r['annee']==2026]
    print(month,len(prices),median(prices))
