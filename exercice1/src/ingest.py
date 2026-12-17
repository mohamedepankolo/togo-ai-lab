"""Chargement PostgreSQL transactionnel d'un fichier à la fois."""
import hashlib
import json
import logging
import os
from datetime import date
from pathlib import Path
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from clean import process, references, read_csv_bytes, FIELDS

logging.basicConfig(level=logging.INFO, format='%(message)s')
log = logging.getLogger(__name__)
def emit(level, **payload):
    getattr(log,level.lower())(json.dumps(dict(niveau=level,**payload),ensure_ascii=False))

def connect():
    return psycopg.connect(host=os.environ.get('PGHOST','db'), dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],password=os.environ['POSTGRES_PASSWORD'],row_factory=dict_row)

def main():
    markets,factors=references(Path(os.environ.get('REF_DIR','/data')))
    cutoff=date.fromisoformat(os.environ.get('AS_OF_DATE',date.today().isoformat()))
    with connect() as conn:
        with conn.transaction():
            conn.execute(Path('/app/sql/schema.sql').read_text())
            for m in markets.values():
                conn.execute('INSERT INTO core.marches VALUES (%(code_marche)s,%(nom_marche)s,%(prefecture)s,%(region)s) ON CONFLICT(code_marche) DO UPDATE SET nom_marche=excluded.nom_marche,prefecture=excluded.prefecture,region=excluded.region',m)
            for (p,_),(q,ref,u) in factors.items():
                conn.execute('INSERT INTO core.conversions VALUES (%s,%s,%s,%s) ON CONFLICT(produit,unite) DO UPDATE SET quantite_equivalente=excluded.quantite_equivalente,unite_reference=excluded.unite_reference',(p,u,q,ref))
        for file in sorted(Path(os.environ.get('INBOX','/inbox')).glob('*.csv')):
            raw=file.read_bytes(); sha=hashlib.sha256(raw).hexdigest()
            try:
                with conn.transaction():
                    # Sérialise les ingestions concurrentes, y compris le calcul des médianes.
                    conn.execute('SELECT pg_advisory_xact_lock(20261216)')
                    prev=conn.execute('SELECT statut FROM core.ingestion_fichiers WHERE empreinte=%s',(sha,)).fetchone()
                    if prev and prev['statut']=='succes':
                        emit('INFO',fichier=file.name,statut='ignore_deja_traite',empreinte=sha)
                        continue
                    conn.execute("""INSERT INTO core.ingestion_fichiers(empreinte,nom,statut) VALUES (%s,%s,'en_cours')
                    ON CONFLICT(empreinte) DO UPDATE SET nom=excluded.nom,statut='en_cours',horodatage=now(),erreur=NULL""",(sha,file.name))
                    rows=read_csv_bytes(raw)
                    if rows and not set(FIELDS).issubset(rows[0]): raise ValueError('En-tête CSV invalide')
                    current={r['releve_id']:r for r in conn.execute('SELECT * FROM core.releves')}
                    known={r['signature'] for r in conn.execute('SELECT DISTINCT signature FROM staging.releves')}
                    plan,_,_,counts,reasons=process(rows,current,known,markets,factors,cutoff)
                    for it in plan:
                        args=(sha,file.name,it['ligne'],Jsonb(it['brut']),it['signature'],it['statut'])
                        conn.execute('INSERT INTO staging.releves VALUES (%s,%s,%s,%s,%s,%s)',args)
                        if it['statut']=='rejete':
                            conn.execute('INSERT INTO quarantaine.releves VALUES (%s,%s,%s,%s,%s)',(*args[:4],it['motif']))
                        elif it['statut'] in ('insere','maj'):
                            r=dict(it['data'],empreinte=sha,ligne=it['ligne'])
                            cols=list(r)
                            conn.execute('INSERT INTO core.releves('+','.join(cols)+') VALUES ('+','.join('%('+c+')s' for c in cols)+') ON CONFLICT(releve_id) DO UPDATE SET '+','.join(c+'=excluded.'+c for c in cols if c!='releve_id')+' WHERE excluded.date_saisie > core.releves.date_saisie',r)
                    accepted=sum(counts[k] for k in ('insere','maj','obsolete'))
                    conn.execute("""UPDATE core.ingestion_fichiers SET lignes_lues=%s,acceptees=%s,rejetees=%s,doublons=%s,inserees=%s,mises_a_jour=%s,obsoletes=%s,statut='succes' WHERE empreinte=%s""",
                        (len(rows),accepted,counts['rejete'],counts['doublon'],counts['insere'],counts['maj'],counts['obsolete'],sha))
                emit('INFO',fichier=file.name,statut='succes',lignes_lues=len(rows),**dict(counts),rejets=dict(reasons))
            except Exception as e:
                # Le fichier entier a été annulé ; persiste uniquement l'échec du journal.
                with conn.transaction():
                    conn.execute("""INSERT INTO core.ingestion_fichiers(empreinte,nom,statut,erreur) VALUES (%s,%s,'erreur',%s)
                     ON CONFLICT(empreinte) DO UPDATE SET statut='erreur',erreur=excluded.erreur,horodatage=now()
                     WHERE core.ingestion_fichiers.statut<>'succes'""",(sha,file.name,str(e)))
                emit('ERROR',fichier=file.name,erreur=str(e))
                raise
if __name__=='__main__':
    main()
