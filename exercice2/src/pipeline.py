"""PoC autonome : simulateur -> journal durable SQLite -> worker -> vues SQL.
Un seul hôte, processus indépendants. Aucune dépendance Python externe.
"""
import argparse
import csv
import hashlib
import json
import os
import sqlite3
import time
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

TYPES={'PAIEMENT_INITIE':'INITIE','PAIEMENT_REUSSI':'REUSSI','PAIEMENT_ECHOUE':'ECHOUE',
       'PAIEMENT_REMBOURSE':'REMBOURSE','payment.initiated':'INITIE','payment.succeeded':'REUSSI',
       'payment.failed':'ECHOUE','payment.refunded':'REMBOURSE'}
DATA=Path(os.environ.get('DATA_DIR','/data'))
DB=os.environ.get('DB_PATH','/state/paiements.db')
SQL=Path(__file__).with_name('schema.sql')
PRIORITY={'INITIE':0,'ECHOUE':1,'REUSSI':2,'REMBOURSE':3}

def connect(db=DB):
    conn=sqlite3.connect(db,timeout=30,isolation_level=None)
    conn.row_factory=sqlite3.Row
    conn.execute('PRAGMA busy_timeout=30000')
    conn.execute('PRAGMA foreign_keys=ON')
    conn.execute('PRAGMA synchronous=FULL')
    return conn

def initialize(db=DB, data=DATA):
    Path(db).parent.mkdir(parents=True,exist_ok=True)
    with connect(db) as c:
        c.execute('PRAGMA journal_mode=WAL')
        c.executescript(SQL.read_text())
        with (data/'services_ref.csv').open(encoding='utf-8-sig',newline='') as f:
            c.executemany('INSERT OR REPLACE INTO services VALUES(?,?,?)',
                [(r['service_code'],r['libelle'],int(r['montant_reference_xof'])) for r in csv.DictReader(f)])
    c.close()

def timestamp(value):
    if type(value) is int: # v2 : epoch millisecondes
        return value
    if not isinstance(value,str): raise ValueError('horodatage_invalide')
    try:
        dt=datetime.fromisoformat(value.replace('Z','+00:00'))
        if dt.tzinfo is None: dt=dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp()*1000)
    except (ValueError,OverflowError): raise ValueError('horodatage_invalide')

def utc(ms):
    return datetime.fromtimestamp(ms/1000,timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')

def required(value, name):
    if not isinstance(value,str) or not value.strip(): raise ValueError(name+'_absent')
    return value.strip()

def canonical(raw, services):
    try: obj=json.loads(raw)
    except (json.JSONDecodeError,UnicodeError): raise ValueError('json_illisible')
    if not isinstance(obj,dict): raise ValueError('objet_json_attendu')
    version=obj.get('schema_version',1)
    try:
        if version==2:
            event_id=obj['eventId']; tx=obj['tx']; txid=tx['id']; kind=obj['eventType']
            ts=obj['occurredAt']; amount=tx['amount']; currency=tx['currency']; service=obj['service']['code']
            method=obj['payment']['method']; provider=obj['payment']['provider']
            channel=provider.upper() if method=='mobile_money' else 'CARTE' if method=='carte_bancaire' else ''
            region=(obj.get('geo') or {}).get('region')
            reason=(obj.get('failure') or {}).get('code')
        elif version==1:
            event_id=obj['event_id']; txid=obj['transaction_id']; kind=obj['type']; ts=obj['ts']
            amount=obj['montant']; currency=obj['devise']; service=obj['service_code']; channel=obj['canal']
            region=obj.get('region'); reason=obj.get('motif_echec')
        else: raise ValueError('version_inconnue')
    except (KeyError,TypeError,AttributeError): raise ValueError('structure_incomplete')
    event_id=required(event_id,'event_id'); txid=required(txid,'transaction_id')
    if not isinstance(kind,str) or kind not in TYPES: raise ValueError('type_inconnu')
    if not isinstance(channel,str) or channel.upper() not in ('TMONEY','FLOOZ','CARTE'): raise ValueError('canal_inconnu')
    channel=channel.upper()
    if not isinstance(service,str) or service not in services: raise ValueError('service_inconnu')
    if currency!='XOF': raise ValueError('devise_inconnue')
    try:
        num=Decimal(str(amount))
        if not num.is_finite() or num<=0 or num!=num.to_integral_value() or num>9223372036854775807:
            raise InvalidOperation
    except (InvalidOperation,ValueError): raise ValueError('montant_invalide')
    ms=timestamp(ts)
    try: stamp=utc(ms)
    except (ValueError,OverflowError,OSError): raise ValueError('horodatage_invalide')
    if region is not None and not isinstance(region,str): raise ValueError('region_invalide')
    if reason is not None and not isinstance(reason,str): raise ValueError('motif_invalide')
    return (event_id,txid,TYPES[kind],ms,stamp,int(num),service,channel,region,reason,version,PRIORITY[TYPES[kind]])

def simulate(file, rate, db=DB, data=DATA, batch=100):
    if rate<=0 or batch<=0: raise ValueError('rate et batch doivent être positifs')
    initialize(db,data)
    with file.open('rb') as f:
        fingerprint=hashlib.file_digest(f,'sha256').hexdigest()
    sent=0; start=time.monotonic()
    c=connect(db)
    try:
        with file.open('rb') as f:
            chunk=[]
            def commit():
                nonlocal sent
                if not chunk:return
                c.execute('BEGIN IMMEDIATE')
                try:
                    c.executemany('INSERT OR IGNORE INTO raw_messages(source_sha,source_name,line_no,payload) VALUES(?,?,?,?)',chunk)
                    c.commit()
                except Exception: c.rollback();raise
                sent+=len(chunk);chunk.clear()
                time.sleep(max(0,sent/rate-(time.monotonic()-start)))
            for n,line in enumerate(f,1):
                chunk.append((fingerprint,file.name,n,line))
                if len(chunk)>=min(batch,max(1,int(rate/5))): commit()
            commit()
    finally:c.close()
    print(json.dumps({'source':file.name,'lignes_rejouees':sent,'debit_cible':rate,'secondes':round(time.monotonic()-start,2)}),flush=True)

def rebuild_transaction(c,txid):
    events=c.execute('SELECT * FROM events WHERE transaction_id=? ORDER BY ts_ms,priority,event_id',(txid,)).fetchall()
    current=events[-1]
    init=next((r for r in reversed(events) if r['type']=='INITIE'),None)
    success=next((r for r in reversed(events) if r['type']=='REUSSI'),None)
    completed=next((r for r in reversed(events) if r['type'] in ('REUSSI','ECHOUE')),None)
    refund=next((r for r in reversed(events) if r['type']=='REMBOURSE'),None)
    region=next((r['region'] for r in reversed(events) if r['region']),None)
    c.execute("""INSERT INTO transactions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
      ON CONFLICT(transaction_id) DO UPDATE SET
      etat=excluded.etat,ts_ms=excluded.ts_ms,service=excluded.service,canal=excluded.canal,region=excluded.region,
      montant_initie=excluded.montant_initie,montant_reussi=excluded.montant_reussi,
      ts_reussi=excluded.ts_reussi,ts_rembourse=excluded.ts_rembourse,
      etat_terminal=excluded.etat_terminal,ts_terminal=excluded.ts_terminal,
      canal_terminal=excluded.canal_terminal,service_terminal=excluded.service_terminal,
      ecart_montant=excluded.ecart_montant,montant_rembourse=excluded.montant_rembourse,ts_utc=excluded.ts_utc""",
      (txid,current['type'],current['ts_ms'],current['service'],current['canal'],region,
       init['montant'] if init else None,success['montant'] if success else None,
       success['ts_ms'] if success else None,refund['ts_ms'] if refund else None,
       completed['type'] if completed else None,completed['ts_ms'] if completed else None,
       completed['canal'] if completed else None,completed['service'] if completed else None,
       int(bool(init and success and init['montant']!=success['montant'])),
       refund['montant'] if refund else None,current['ts_utc']))

def worker(db=DB, data=DATA, batch=200, once=False, pause=0):
    initialize(db,data)
    c=connect(db)
    services={r[0] for r in c.execute('SELECT service_code FROM services')}
    try:
        while True:
            # Lecture sans verrou d'écriture lorsqu'il n'y a rien à traiter.
            if not c.execute("SELECT 1 FROM raw_messages WHERE statut='pending' LIMIT 1").fetchone():
                if once:break
                time.sleep(.1);continue
            c.execute('BEGIN IMMEDIATE')
            try:
                rows=c.execute("SELECT * FROM raw_messages WHERE statut='pending' ORDER BY id LIMIT ?",(batch,)).fetchall()
                changed=set()
                counts=Counter()
                for row in rows:
                    motif=None
                    try: event=canonical(row['payload'],services)
                    except ValueError as e: status='rejete';motif=str(e)
                    else:
                        prior=c.execute('SELECT * FROM events WHERE event_id=?',(event[0],)).fetchone()
                        if prior:
                            # Le même event_id avec un contenu canonique différent est une
                            # collision à examiner, pas un doublon silencieux.
                            status='doublon' if tuple(prior)[0:12]==event else 'rejete'
                            if status=='rejete':motif='event_id_conflit'
                        else:
                            c.execute('INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(*event,row['id']))
                            changed.add(event[1]); status='accepte'
                    c.execute('UPDATE raw_messages SET statut=?,motif=?,processed_at=CURRENT_TIMESTAMP WHERE id=?',(status,motif,row['id']))
                    counts[status]+=1
                for txid in changed: rebuild_transaction(c,txid)
                # L'accusé de traitement et la projection sont validés ensemble.
                if pause:time.sleep(pause)
                c.commit()
                if rows: print(json.dumps(dict(niveau='INFO',batch=len(rows),**counts)),flush=True)
            except Exception:
                c.rollback();raise
    finally:c.close()

def monitor(db=DB,data=DATA,interval=15,once=False):
    initialize(db,data)
    c=connect(db)
    try:
        while True:
            c.execute('BEGIN IMMEDIATE')
            try:
                points=c.execute('SELECT * FROM v_alertes').fetchall()
                live={(r['canal'],r['fin_ms']) for r in points}
                old={(r['canal'],r['fin_ms']) for r in c.execute('SELECT canal,fin_ms FROM alertes_observees WHERE actif=1')}
                c.executemany("""INSERT INTO alertes_observees(canal,fin_ms,termines,echecs,taux_echec,actif)
                    VALUES(?,?,?,?,?,1) ON CONFLICT(canal,fin_ms) DO UPDATE SET
                    termines=excluded.termines,echecs=excluded.echecs,taux_echec=excluded.taux_echec,
                    actif=1,derniere_observation=CURRENT_TIMESTAMP""",
                    [(r['canal'],r['fin_ms'],r['termines'],r['echecs'],r['taux_echec']) for r in points])
                c.executemany('UPDATE alertes_observees SET actif=0,derniere_observation=CURRENT_TIMESTAMP WHERE canal=? AND fin_ms=?',list(old-live))
                c.commit()
                if live-old or old-live:
                    print(json.dumps(dict(niveau='INFO',nouvelles_alertes=len(live-old),alertes_retractees=len(old-live))),flush=True)
            except Exception: c.rollback();raise
            if once: break
            time.sleep(interval)
    finally: c.close()

def query(c,sql):
    return [dict(r) for r in c.execute(sql)]

def alerts_episodes(points):
    episodes=[]
    for r in points:
        if not episodes or episodes[-1]['canal']!=r['canal'] or r['fin_ms']-episodes[-1]['fin_ms']>900000:
            episodes.append(dict(canal=r['canal'],debut_ms=r['fin_ms'],fin_ms=r['fin_ms'],points=1,
                                 max_taux=r['taux_echec'],max_termines=r['termines']))
        else:
            e=episodes[-1];e['fin_ms']=r['fin_ms'];e['points']+=1
            e['max_taux']=max(e['max_taux'],r['taux_echec']);e['max_termines']=max(e['max_termines'],r['termines'])
    return [dict(canal=e['canal'],premier_signal_utc=utc(e['debut_ms']),dernier_signal_utc=utc(e['fin_ms']),
                 points=e['points'],taux_max_pct=round(100*e['max_taux'],2),max_termines=e['max_termines']) for e in episodes]

def reconciliation(c,data):
    with (data/'releve_operateur_tmoney_2026-11.csv').open(encoding='utf-8-sig',newline='') as f:
        op=list(csv.DictReader(f,delimiter=';'))
    operators={}
    for r in op:operators.setdefault(r['transaction_id'],[]).append(int(r['montant']))
    platform={r['transaction_id']:r['montant_reussi'] for r in c.execute("SELECT transaction_id,montant_reussi FROM transactions WHERE canal_terminal='TMONEY' AND montant_reussi IS NOT NULL")}
    cnt=Counter()
    for k in sorted(operators.keys()|platform.keys()):
        if k not in operators: cnt['plateforme_seule']+=1
        elif k not in platform: cnt['operateur_seul']+=1
        elif len(operators[k])!=1:cnt['plusieurs_lignes_operateur']+=1
        elif platform[k]!=operators[k][0]:cnt['montant_different']+=1
        else:cnt['concordants']+=1
    return dict(lignes_operateur=len(op),transactions_operateur=len(operators),transactions_plateforme=len(platform),**dict(sorted(cnt.items())))

def report(db=DB,data=DATA,output=None):
    c=connect(db)
    # Un seul snapshot de lecture pour tous les indicateurs.
    c.execute('BEGIN')
    try:
        points=query(c,'SELECT * FROM v_alertes ORDER BY canal,fin_ms')
        report={
          'messages':query(c,'SELECT statut,count(*) n FROM raw_messages GROUP BY statut ORDER BY statut'),
          'rejets':query(c,"SELECT motif,count(*) n FROM raw_messages WHERE statut='rejete' GROUP BY motif ORDER BY motif"),
          'transactions':query(c,'SELECT etat,count(*) n FROM transactions GROUP BY etat ORDER BY etat'),
          'encaissements':query(c,"SELECT canal,count(*) n,sum(montant_reussi) montant_net FROM transactions WHERE etat='REUSSI' GROUP BY canal ORDER BY canal"),
          'montant_net_total':c.execute("SELECT coalesce(sum(montant_reussi),0) FROM transactions WHERE etat='REUSSI'").fetchone()[0],
          'ecarts_montant':c.execute('SELECT count(*) FROM transactions WHERE ecart_montant=1').fetchone()[0],
          'region_absente_evenements':c.execute('SELECT count(*) FROM events WHERE region IS NULL').fetchone()[0],
          'alertes_points':len(points),'episodes':alerts_episodes(points),
          'rapprochement_tmoney':reconciliation(c,data)
        }
        # Empreintes déterministes des projections métier et des statuts bruts, sans horodatages techniques.
        for table,order in [('events','event_id'),('transactions','transaction_id'),
                            ('v_indicateurs_15min','fenetre_ms,canal,service'),('v_alertes','canal,fin_ms')]:
            h=hashlib.sha256()
            for r in c.execute(f'SELECT * FROM {table} ORDER BY {order}'):
                vals=dict(r);vals.pop('raw_id',None)
                h.update(json.dumps(vals,ensure_ascii=False,sort_keys=True).encode()+b'\n')
            report['sha256_'+table]=h.hexdigest()
        h=hashlib.sha256()
        for r in c.execute('SELECT source_sha,line_no,statut,motif FROM raw_messages ORDER BY source_sha,line_no'):
            h.update(json.dumps(tuple(r)).encode()+b'\n')
        report['sha256_raw_statuts']=h.hexdigest()
        if output:
            output.mkdir(parents=True,exist_ok=True)
            (output/'controle.json').write_text(json.dumps(report,indent=2,ensure_ascii=False)+'\n',encoding='utf-8')
            for name,rows in [('alertes.csv',points),('indicateurs_15min.csv',query(c,'SELECT * FROM v_indicateurs_15min ORDER BY fenetre_ms,canal,service')),
                ('ecarts_montants.csv',query(c,'SELECT * FROM transactions WHERE ecart_montant=1 ORDER BY transaction_id'))]:
                with (output/name).open('w',encoding='utf-8',newline='') as f:
                    if rows:
                        writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
        return report
    finally:c.rollback();c.close()

def replay_raw(target,db=DB,data=DATA):
    """Reconstruction isolée depuis le journal brut, sans exporter ni altérer la base active."""
    if Path(target).exists(): raise FileExistsError('Choisir un nouveau fichier de base cible')
    initialize(target,data)
    src=connect(db); dst=connect(target)
    try:
        src.execute('BEGIN')
        dst.execute('BEGIN IMMEDIATE')
        dst.executemany("""INSERT INTO raw_messages(id,source_sha,source_name,line_no,payload,received_at)
            VALUES(?,?,?,?,?,?)""",src.execute("SELECT id,source_sha,source_name,line_no,payload,received_at FROM raw_messages ORDER BY id"))
        dst.commit()
    except Exception:
        dst.rollback();raise
    finally:
        src.rollback();src.close();dst.close()
    worker(target,data,once=True)

def wait_pending(db=DB,timeout=300):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        c=connect(db)
        n=c.execute("SELECT count(*) FROM raw_messages WHERE statut='pending'").fetchone()[0];c.close()
        if n==0:return
        time.sleep(.25)
    raise TimeoutError('Messages encore en attente')

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--db',default=DB);p.add_argument('--data',type=Path,default=DATA)
    sp=p.add_subparsers(dest='command',required=True)
    sp.add_parser('init')
    replay=sp.add_parser('replay');replay.add_argument('--target',required=True)
    m=sp.add_parser('monitor');m.add_argument('--interval',type=float,default=15);m.add_argument('--once',action='store_true')
    s=sp.add_parser('simulate');s.add_argument('--file',type=Path);s.add_argument('--rate',type=float,default=500);s.add_argument('--batch',type=int,default=100)
    w=sp.add_parser('worker');w.add_argument('--batch',type=int,default=200);w.add_argument('--once',action='store_true');w.add_argument('--pause',type=float,default=0)
    r=sp.add_parser('report');r.add_argument('--output',type=Path)
    wait=sp.add_parser('wait');wait.add_argument('--timeout',type=int,default=300)
    q=sp.add_parser('query');q.add_argument('sql')
    a=p.parse_args()
    if a.command=='init':initialize(a.db,a.data)
    elif a.command=='replay':replay_raw(a.target,a.db,a.data)
    elif a.command=='monitor':monitor(a.db,a.data,a.interval,a.once)
    elif a.command=='simulate':simulate(a.file or a.data/'paiements_eservices_2026-11.jsonl',a.rate,a.db,a.data,a.batch)
    elif a.command=='worker':worker(a.db,a.data,a.batch,a.once,a.pause)
    elif a.command=='report':print(json.dumps(report(a.db,a.data,a.output),ensure_ascii=False,indent=2))
    elif a.command=='wait':wait_pending(a.db,a.timeout)
    elif a.command=='query':
        c=connect(a.db);c.execute('PRAGMA query_only=ON')
        print(json.dumps(query(c,a.sql),ensure_ascii=False,indent=2));c.close()
if __name__=='__main__':main()
