SELECT nom,statut,lignes_lues,acceptees,rejetees,doublons,inserees,mises_a_jour,obsoletes,rejets_par_motif
FROM core.v_controle_fichiers ORDER BY nom;
SELECT count(*) AS releves_valides FROM core.releves;
SELECT annee,mois,count(*) AS nb_releves,
 round((percentile_cont(0.5) WITHIN GROUP(ORDER BY prix_reference))::numeric,6) AS mediane_mais_xof_kg
FROM core.releves WHERE produit='Maïs' GROUP BY annee,mois ORDER BY annee,mois;
SELECT * FROM core.v_alertes_hausse ORDER BY annee,mois,region,produit;
