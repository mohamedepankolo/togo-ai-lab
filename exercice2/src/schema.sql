CREATE TABLE IF NOT EXISTS services(service_code TEXT PRIMARY KEY,libelle TEXT NOT NULL,montant_reference INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS raw_messages(
 id INTEGER PRIMARY KEY,source_sha TEXT NOT NULL,source_name TEXT NOT NULL,line_no INTEGER NOT NULL,
 payload BLOB NOT NULL,received_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,processed_at TEXT,
 statut TEXT NOT NULL DEFAULT 'pending' CHECK(statut IN ('pending','accepte','doublon','rejete')),
 motif TEXT,UNIQUE(source_sha,line_no)
);
CREATE INDEX IF NOT EXISTS ix_raw_pending ON raw_messages(id) WHERE statut='pending';
CREATE TABLE IF NOT EXISTS events(
 event_id TEXT PRIMARY KEY,transaction_id TEXT NOT NULL,type TEXT NOT NULL CHECK(type IN ('INITIE','REUSSI','ECHOUE','REMBOURSE')),
 ts_ms INTEGER NOT NULL,ts_utc TEXT NOT NULL,montant INTEGER NOT NULL CHECK(montant>0),
 service TEXT NOT NULL REFERENCES services(service_code),canal TEXT NOT NULL CHECK(canal IN ('TMONEY','FLOOZ','CARTE')),
 region TEXT,motif_echec TEXT,schema_version INTEGER NOT NULL,priority INTEGER NOT NULL,
 raw_id INTEGER NOT NULL UNIQUE REFERENCES raw_messages(id)
);
CREATE INDEX IF NOT EXISTS ix_events_tx ON events(transaction_id,ts_ms,priority);
CREATE TABLE IF NOT EXISTS transactions(
 transaction_id TEXT PRIMARY KEY,etat TEXT NOT NULL,ts_ms INTEGER NOT NULL,service TEXT NOT NULL,
 canal TEXT NOT NULL,region TEXT,montant_initie INTEGER,montant_reussi INTEGER,ts_reussi INTEGER,ts_rembourse INTEGER,
 etat_terminal TEXT,ts_terminal INTEGER,canal_terminal TEXT,service_terminal TEXT,
 ecart_montant INTEGER NOT NULL CHECK(ecart_montant IN (0,1)),montant_rembourse INTEGER,ts_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_tx_terminal ON transactions(canal_terminal,ts_terminal);
CREATE VIEW IF NOT EXISTS v_quarantaine AS SELECT id,source_name,source_sha,line_no,payload,motif FROM raw_messages WHERE statut='rejete';
CREATE VIEW IF NOT EXISTS v_ecarts_montant AS SELECT * FROM transactions WHERE ecart_montant=1;
-- Fenêtres UTC de 15 minutes : encaissements bruts au succès, remboursements à leur date,
-- transactions terminées au dernier succès/échec métier ; pas de double comptage par transaction.
CREATE VIEW IF NOT EXISTS v_indicateurs_15min AS
WITH facts AS (
 SELECT ts_reussi AS ts,canal,service,1 AS nb_succes,0 AS nb_echecs,0 AS nb_rembourses,montant_reussi AS encaisse,0 AS rembourse
 FROM transactions WHERE ts_reussi IS NOT NULL
 UNION ALL
 SELECT ts_terminal,canal_terminal,service_terminal,0,1,0,0,0 FROM transactions WHERE etat_terminal='ECHOUE'
 UNION ALL
 SELECT ts_rembourse,canal,service,0,0,1,0,montant_rembourse FROM transactions WHERE ts_rembourse IS NOT NULL
)
SELECT (ts/900000)*900000 AS fenetre_ms,datetime((ts/900000)*900,'unixepoch') AS fenetre_utc,
 canal,service,sum(nb_succes) AS nb_succes,sum(nb_echecs) AS nb_echecs,
 sum(nb_rembourses) AS nb_rembourses,sum(encaisse) AS montant_brut,sum(rembourse) AS montant_rembourse,
 sum(encaisse)-sum(rembourse) AS montant_net
FROM facts GROUP BY fenetre_ms,canal,service;
-- B2 : fenêtre glissante des 15 minutes précédant chaque fin de transaction.
-- RANGE utilise le temps métier (millisecondes) et non le rang des lignes.
CREATE VIEW IF NOT EXISTS v_alertes AS
WITH rolled AS (
 SELECT canal_terminal AS canal,ts_terminal AS fin_ms,
 count(*) OVER w AS termines,
 sum(CASE WHEN etat_terminal='ECHOUE' THEN 1 ELSE 0 END) OVER w AS echecs
 FROM transactions WHERE ts_terminal IS NOT NULL
 WINDOW w AS(PARTITION BY canal_terminal ORDER BY ts_terminal RANGE BETWEEN 899999 PRECEDING AND CURRENT ROW)
)
SELECT DISTINCT canal,fin_ms,termines,echecs,1.0*echecs/termines AS taux_echec
FROM rolled WHERE termines>=10 AND 5*echecs>2*termines;
-- Audit des signaux observés au fil de l'eau (peut diverger des signaux finaux
-- après arrivée tardive ; le résultat final de référence est v_alertes).
CREATE TABLE IF NOT EXISTS alertes_observees(
 canal TEXT NOT NULL,fin_ms INTEGER NOT NULL,termines INTEGER NOT NULL,echecs INTEGER NOT NULL,taux_echec REAL NOT NULL,
 actif INTEGER NOT NULL CHECK(actif IN (0,1)),
 premiere_detection TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
 derniere_observation TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
 PRIMARY KEY(canal,fin_ms)
);
