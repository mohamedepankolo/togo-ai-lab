import json
import tempfile
import unittest
from pathlib import Path
from pipeline import canonical, timestamp, initialize, simulate, worker, connect, replay_raw

def raw(event_id, kind, ts, amount=2000, region=None):
    return json.dumps(dict(event_id=event_id, transaction_id='TX1', type='PAIEMENT_'+kind,
        ts=ts,montant=amount,devise='XOF',canal='TMONEY',service_code='CJ-B3',region=region)).encode()

class PipelineTests(unittest.TestCase):
    def test_canonical(self):
        v2=dict(schema_version=2,eventId='E1',eventType='payment.succeeded',occurredAt=1793496774499,
            tx=dict(id='TX1',amount='2000.00',currency='XOF'),service=dict(code='CJ-B3'),
            payment=dict(method='mobile_money',provider='flooz'),geo=None)
        event=canonical(json.dumps(v2).encode(),{'CJ-B3'})
        self.assertEqual((event[2],event[5],event[7],event[8]),('REUSSI',2000,'FLOOZ',None))
        self.assertEqual(timestamp('2026-11-01 00:00:00'),timestamp('2026-11-01T00:00:00Z'))
        self.assertEqual(timestamp('2026-11-01T01:00:00+01:00'),timestamp('2026-11-01T00:00:00Z'))
        with self.assertRaises(ValueError): canonical(b'null',{'CJ-B3'})
        with self.assertRaises(ValueError): canonical(raw('E1','REUSSI','2026-11-01T00:00:00Z',1.5),{'CJ-B3'})
    def test_late_duplicate_and_replay(self):
        with tempfile.TemporaryDirectory() as td:
            data=Path(td)
            (data/'services_ref.csv').write_text('service_code,libelle,montant_reference_xof\nCJ-B3,Casier,2000\n')
            db=str(data/'db.sqlite');initialize(db,data)
            f=data/'events.jsonl'
            success=raw('E2','REUSSI','2026-11-01T00:01:00Z',2500)
            init=raw('E1','INITIE','2026-11-01T00:00:00Z',2000,'Maritime')
            f.write_bytes(b'\n'.join([success,success,b'null',init])+b'\n')
            simulate(f,10000,db,data);worker(db,data,once=True)
            simulate(f,10000,db,data);worker(db,data,once=True)
            c=connect(db)
            tx=c.execute('SELECT * FROM transactions').fetchone()
            self.assertEqual((tx['etat'],tx['montant_reussi'],tx['region'],tx['ecart_montant']),('REUSSI',2500,'Maritime',1))
            self.assertEqual(c.execute('SELECT count(*) FROM raw_messages').fetchone()[0],4)
            self.assertEqual(c.execute('SELECT count(*) FROM events').fetchone()[0],2)
            self.assertEqual(c.execute("SELECT count(*) FROM raw_messages WHERE statut='doublon'").fetchone()[0],1)
            self.assertEqual(c.execute("SELECT count(*) FROM raw_messages WHERE statut='rejete'").fetchone()[0],1)
            c.close()
            target=str(data/'replay.sqlite');replay_raw(target,db,data)
            c=connect(target);self.assertEqual(c.execute('SELECT count(*) FROM transactions').fetchone()[0],1);c.close()
