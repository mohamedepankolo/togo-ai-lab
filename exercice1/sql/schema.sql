CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS quarantaine;
CREATE TABLE IF NOT EXISTS core.ingestion_fichiers (
  empreinte char(64) PRIMARY KEY, nom text NOT NULL,
  horodatage timestamptz NOT NULL DEFAULT now(),
  lignes_lues integer NOT NULL DEFAULT 0,
  acceptees integer NOT NULL DEFAULT 0,
  rejetees integer NOT NULL DEFAULT 0,
  doublons integer NOT NULL DEFAULT 0,
  inserees integer NOT NULL DEFAULT 0,
  mises_a_jour integer NOT NULL DEFAULT 0,
  obsoletes integer NOT NULL DEFAULT 0,
  statut text NOT NULL CHECK(statut IN ('en_cours','succes','erreur')),
  erreur text
);
CREATE TABLE IF NOT EXISTS core.marches (
 code_marche text PRIMARY KEY, nom_marche text NOT NULL, prefecture text NOT NULL, region text NOT NULL
);
CREATE TABLE IF NOT EXISTS core.conversions (
 produit text NOT NULL, unite text NOT NULL, quantite_equivalente numeric NOT NULL CHECK(quantite_equivalente>0),
 unite_reference text NOT NULL CHECK(unite_reference IN ('kg','l')), PRIMARY KEY(produit,unite)
);
CREATE TABLE IF NOT EXISTS staging.releves (
 empreinte char(64) REFERENCES core.ingestion_fichiers(empreinte), fichier text NOT NULL,
 ligne integer CHECK(ligne>1), brut jsonb NOT NULL, signature char(64) NOT NULL,
 statut text NOT NULL CHECK(statut IN ('insere','maj','obsolete','doublon','rejete')),
 PRIMARY KEY(empreinte,ligne)
);
CREATE INDEX IF NOT EXISTS ix_staging_signature ON staging.releves(signature);
CREATE TABLE IF NOT EXISTS quarantaine.releves (
 empreinte char(64), fichier text NOT NULL, ligne integer, brut jsonb NOT NULL, motif text NOT NULL,
 PRIMARY KEY(empreinte,ligne), FOREIGN KEY(empreinte,ligne) REFERENCES staging.releves(empreinte,ligne)
);
CREATE TABLE IF NOT EXISTS core.releves (
 releve_id text PRIMARY KEY, date_releve date NOT NULL, code_marche text NOT NULL REFERENCES core.marches(code_marche),
 produit text NOT NULL, unite_reference text NOT NULL CHECK(unite_reference IN ('kg','l')),
 prix_reference numeric(20,6) NOT NULL CHECK(prix_reference>0), enqueteur text, date_saisie timestamp NOT NULL,
 annee integer NOT NULL, mois integer NOT NULL CHECK(mois BETWEEN 1 AND 12),
 semaine_iso integer NOT NULL CHECK(semaine_iso BETWEEN 1 AND 53), region text NOT NULL,
 empreinte char(64), ligne integer, FOREIGN KEY(empreinte,ligne) REFERENCES staging.releves(empreinte,ligne)
);
CREATE INDEX IF NOT EXISTS ix_core_analyse ON core.releves(region,produit,annee,mois);
CREATE INDEX IF NOT EXISTS ix_core_date ON core.releves(date_releve);
CREATE OR REPLACE VIEW core.v_prix_mensuels AS
WITH agg AS (
 SELECT annee,mois,region,produit,avg(prix_reference) AS prix_moyen,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY prix_reference) AS prix_median,
 count(*) AS nb_releves, make_date(annee,mois,1) AS periode
 FROM core.releves GROUP BY annee,mois,region,produit
), prev AS (
 SELECT *,lag(prix_median) OVER w AS mediane_precedente,lag(periode) OVER w AS periode_precedente
 FROM agg WINDOW w AS(PARTITION BY region,produit ORDER BY periode)
)
SELECT annee,mois,region,produit,prix_moyen,prix_median,nb_releves,
 CASE WHEN periode_precedente=periode - interval '1 month'
 THEN 100*(prix_median-mediane_precedente)/NULLIF(mediane_precedente,0) END AS variation_pct
FROM prev;
CREATE OR REPLACE VIEW core.v_alertes_hausse AS SELECT * FROM core.v_prix_mensuels WHERE variation_pct>15;
CREATE OR REPLACE VIEW core.v_controle_fichiers AS
 SELECT f.*, COALESCE((SELECT jsonb_object_agg(motif,n) FROM
 (SELECT motif,count(*) n FROM quarantaine.releves q WHERE q.empreinte=f.empreinte GROUP BY motif) t),'{}'::jsonb) AS rejets_par_motif
 FROM core.ingestion_fichiers f;
