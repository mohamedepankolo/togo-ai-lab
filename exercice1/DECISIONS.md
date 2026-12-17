# Décisions techniques — exercice 1

| Choix retenu | Alternative écartée | Justification / compromis |
|---|---|---|
| Python stdlib + psycopg et PostgreSQL 16 | Spark, Airflow, pandas obligatoire | Volumes modestes, peu de services à exploiter ; lisibilité ; traitement en mémoire à remplacer à grande échelle. |
| SHA-256 des octets + journal PostgreSQL | Détection seulement par nom ou mtime | Le même contenu renommé ne doit pas être chargé. Un fichier modifié est un nouveau dépôt. |
| Transaction par fichier et verrou consultatif | Commit par ligne ou plusieurs workers concurrents | État métier atomique et médianes cohérentes ; réduit le parallélisme. |
| Staging brut et quarantaine en JSONB | Écraser les données ou perdre la ligne rejetée | Audit complet, numéros de ligne et motif, souplesse d'entrée. |
| Dictionnaire explicite produit + référentiel | Fuzzy matching automatique | Évite de confondre deux produits ; synonymes observés et documentés. |
| Decimal, conversion fixe du taux et unité | Float et prix bruts | Comparabilité XOF/kg ou XOF/l ; six décimales. |
| Médiane nationale produit/mois ×5, et /5 | Moyenne ± écart-type, seuil monétaire unique | Robuste aux extrêmes, laisse les variations raisonnables ; calibrage métier nécessaire. |
| Version valide la plus récente, égalité conserve la première | Écraser systématiquement, garder première version | Applique la date_saisie ; un correctif corrompu ne détruit pas un relevé validé. Les timestamps de saisie ne sont pas utilisés comme date de relevé. |
| Date de référence test configurable | Date système non reproductible | Les chiffres restent stables dans le temps. |
| Accepter les enquêteurs manquants, rejeter les défauts métier imposés | Imposer arbitrairement NOT NULL sur enquêteur | Le sujet ne rend pas l'enquêteur obligatoire ; garde les relevés exploitables. |
| Vue PostgreSQL avec LAG ; pas de dashboard | Tableau calculé hors base ou Metabase | Le SQL répond au besoin et reste vérifiable ; dashboard bonus non nécessaire. |
| Une seule raison principale par rejet | Liste de tous les défauts simultanés | Compteurs réconciliables avec les lignes rejetées ; le brut permet de réexaminer. |
| Volume PostgreSQL local | Stockage éphémère de conteneur | Persistance entre relances ; sauvegardes externes à prévoir en production. |
