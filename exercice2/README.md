# Exercice 2 — Paiements e-services en quasi temps réel

PoC fonctionnel conçu pour un hébergement sur site et une équipe réduite. Le modèle canonique, la file durable, le worker, le moniteur d'alertes, les vues analytiques et le simulateur n'utilisent que Python et SQLite (logiciels libres). Voir [ARCHITECTURE.md](ARCHITECTURE.md) et [DECISIONS.md](DECISIONS.md).

## 1. Démarrage

```bash
cd exercice2
docker compose up --build -d
docker compose ps
```

`init` se termine normalement une fois le schéma créé. Worker et moniteur restent actifs. Dans un terminal, lancer le replay du fichier d'origine à un débit réglable :

```bash
docker compose run --rm simulateur
# ou, pour un débit de 5 000 événements/s :
docker compose run --rm simulateur python src/pipeline.py simulate --rate 5000
```

Le débit peut être 50, 500 ou 5 000 par exemple ; il est régulé par le simulateur, et limité en pratique par les ressources de l'hôte. Les lignes invalides sont transmises telles quelles. Une fois le simulateur terminé :

```bash
docker compose run --rm cli wait --timeout 300
docker compose run --rm cli report --output /results
```

Le code vérifie que la file pending est vide avant que le rapport soit considéré final. Les fichiers sont écrits dans `results/` : contrôle JSON, alertes détaillées, indicateurs quart d'heure et écarts de montant. Le dossier [controle/](controle/) contient les résultats produits pendant la validation locale.

### Consultation pendant le traitement

```bash
docker compose logs -f worker moniteur
docker compose run --rm cli query "SELECT statut,count(*) n FROM raw_messages GROUP BY statut"
docker compose run --rm cli query "SELECT * FROM v_indicateurs_15min ORDER BY fenetre_ms DESC LIMIT 20"
docker compose run --rm cli query "SELECT * FROM v_alertes ORDER BY fin_ms DESC LIMIT 20"
docker compose run --rm cli query "SELECT * FROM alertes_observees WHERE actif=1 ORDER BY fin_ms DESC LIMIT 20"
docker compose run --rm cli query "SELECT * FROM transactions ORDER BY ts_ms DESC LIMIT 10"
docker compose run --rm cli query "SELECT * FROM v_ecarts_montant LIMIT 20"
```

Les requêtes sont en lecture seule. Pour consulter les rejets en évitant de sérialiser directement un BLOB binaire :

```bash
docker compose run --rm cli query "SELECT source_name,line_no,motif,hex(payload) AS brut_hex FROM v_quarantaine LIMIT 10"
```

Aucun port réseau n'est ouvert ; le simulateur constitue le producteur de la file durable locale. `docker compose down` arrête les services sans effacer le volume. Ne pas utiliser `down -v` sauf pour supprimer volontairement les données du projet.

## 2. Schéma canonique

| Champ | V1 | V2 | Type canonique |
|---|---|---|---|
| event_id | event_id | eventId | texte, PK |
| transaction_id | transaction_id | tx.id | texte |
| type | type (PAIEMENT_*) | eventType (payment.*) | INITIE, REUSSI, ECHOUE, REMBOURSE |
| ts_ms, ts_utc | ts, ISO avec ou sans timezone | occurredAt, epoch millisecondes | entier ms, ISO UTC |
| montant | montant entier ou chaîne | tx.amount (chaîne décimale) | entier XOF positif (pas d'arrondi) |
| devise | devise | tx.currency | XOF validé, implicite dans le modèle |
| service | service_code | service.code | code du référentiel |
| canal | canal | payment.method, payment.provider | TMONEY, FLOOZ, CARTE |
| region | region (optionnel) | geo.region (geo peut être null) | texte nullable |
| motif_echec | motif_echec | failure.code | texte nullable |
| schema_version | implicite 1 | schema_version = 2 | entier |
| raw_id | — | — | référence de la ligne brute |

Les types v1 `PAIEMENT_INITIE/REUSSI/ECHOUE/REMBOURSE` correspondent respectivement aux types v2 `payment.initiated/succeeded/failed/refunded`. Les horodatages sans fuseau sont interprétés comme UTC. Les événements v2 existent dès le début de novembre dans le fichier : le pipeline se base sur le schéma, jamais sur une date de déploiement supposée.

Les étapes de paiement n'ont pas toutes une région ; celle-ci reste nullable dans l'événement et peut être récupérée depuis un événement de la même transaction. Le référentiel des services sert à valider les codes, non à remplacer les montants réels.

## 3. État courant, indicateurs et alertes

- Recalculer l'état à chaque nouvel événement unique de la transaction : le temps métier le plus récent fait foi ; en cas de même timestamp, priorité INITIE < ECHOUE < REUSSI < REMBOURSE, puis event_id. Une initiation reçue après un succès ne fait pas régresser l'état si son timestamp est antérieur.
- Conserver les montants initié et réussi ; signaler toute différence dans `v_ecarts_montant`.
- Indicateurs par fenêtre fixe UTC `[t, t+15 min[`, canal et service : nombre de succès, échecs, remboursements, montant brut réussi, montant remboursé et net à la date des mouvements.
- Le montant net total de contrôle est la somme du montant réussi des transactions dont l'état final est REUSSI, hors remboursées. Les montants initiés ne sont pas des encaissements.
- Une transaction terminée pour B2 est une transaction avec un résultat REUSSI/ECHOUE, située à l'horodatage du dernier résultat ; un remboursement est postérieur au résultat et ne compte pas comme un nouvel échec.
- B2 : fenêtre glissante de 15 minutes à chaque fin de transaction, par canal. La borne de début est exclue et la fin incluse (précision milliseconde). Une alerte qualifie si termines >= 10 et 5 × echecs > 2 × termines (strictement plus de 40 %).
- Les vues sont recalculées sur les données connues : pas de watermark qui abandonne les retards de plusieurs heures. Le moniteur les observe toutes les 15 secondes et enregistre ou rétracte les signaux.
- Les alertes finales sont consultables dans `v_alertes` ; une succession de signaux séparés de 15 minutes au plus, pour le même canal, est regroupée en un épisode dans le rapport. Ce regroupement sert à l'interprétation et ne modifie pas le déclenchement.

Les chiffres deviennent visibles dès qu'un lot est validé ; le délai de 5 minutes dépend donc du retard de la source et des ressources disponibles, et B2 suppose au moins dix transactions terminées pour se déclencher. C'est une capacité du PoC, pas une garantie de latence mesurée en conditions de production.

## 4. Chiffres calculés sur le flux fourni

### Intégrité du flux

| Contrôle | Nombre |
|---|---:|
| Lignes brutes (y compris lignes vides) | **81 126** |
| Événements canoniques uniques | **78 450** |
| Doublons écartés | **2 353** |
| Messages rejetés | **323** |
| JSON illisible | 263 |
| JSON valide mais pas un objet (null) | 60 |
| Événements uniques sans région | 3 843 |
| Transactions montant initié ≠ montant réussi | 159 |

81 126 = 78 450 + 2 353 + 323. Les compteurs sont calculés depuis raw_messages, et non depuis les seules lignes JSON décodées.

### États finaux

| État | Transactions |
|---|---:|
| INITIE | 2 030 |
| REUSSI | 34 361 |
| ECHOUE | 3 270 |
| REMBOURSE | 386 |
| **Total** | **40 047** |

### Encaissements nets XOF

| Canal | Transactions réussies non remboursées | Montant net XOF |
|---|---:|---:|
| CARTE | 5 219 | 43 278 000 |
| FLOOZ | 13 120 | 112 900 500 |
| TMONEY | 16 022 | 132 704 500 |
| **Total** | **34 361** | **288 883 000** |

Le montant brut des succès, avant remboursements, est de 292 374 500 XOF. Les remboursements représentent 3 491 500 XOF sur le jeu ; le total net des fenêtres est identique au net par état final pour ce jeu.

### Alertes finales

108 points de déclenchement sont regroupés en 8 épisodes. Ces points sont disponibles dans [controle/alertes.csv](controle/alertes.csv). Horaires UTC, taux maximal dans une fenêtre de l'épisode.

| Canal | Premier signal (nov. 2026) | Dernier signal | Points | Taux max |
|---|---|---|---:|---:|
| FLOOZ | 18/11 14:13:42 | 18/11 15:38:31 | 82 | 88,89 % |
| TMONEY | 01/11 09:25:05 | 01/11 09:25:05 | 1 | 41,67 % |
| TMONEY | 06/11 12:20:25 | 06/11 12:23:47 | 3 | 45,45 % |
| TMONEY | 14/11 09:34:17 | 14/11 09:34:17 | 1 | 41,67 % |
| TMONEY | 17/11 17:23:03 | 17/11 17:23:03 | 1 | 42,86 % |
| TMONEY | 18/11 14:36:52 | 18/11 14:39:06 | 7 | 50 % |
| TMONEY | 22/11 13:02:47 | 22/11 13:12:03 | 6 | 50 % |
| TMONEY | 24/11 11:12:25 | 24/11 11:18:40 | 7 | 54,55 % |

L'épisode FLOOZ du 18 novembre est nettement plus durable et intense ; il faut investiguer prioritairement les causes et les motifs de refus côté canal. Les signaux TMONEY sont ponctuels ; le fait qu'une alerte soit levée ne prouve pas une panne opérateur (faible nombre de transactions, solde/PIN, etc.). Aucune fenêtre CARTE ne franchit le seuil selon cette règle. Une référence jury utilisant des fenêtres fixes de 15 minutes plutôt que glissantes peut obtenir moins de points : la définition choisie est explicite.

Pour reproduire :
```bash
docker compose run --rm cli query "SELECT statut,COUNT(*) n FROM raw_messages GROUP BY statut"
docker compose run --rm cli query "SELECT etat,COUNT(*) n FROM transactions GROUP BY etat"
docker compose run --rm cli query "SELECT canal,count(*) n,sum(montant_reussi) montant_net FROM transactions WHERE etat='REUSSI' GROUP BY canal"
docker compose run --rm cli query "SELECT sum(montant_reussi) AS montant_net_total FROM transactions WHERE etat='REUSSI'"
docker compose run --rm cli query "SELECT * FROM v_alertes ORDER BY canal,fin_ms"
docker compose run --rm cli report
```

## 5. Démonstration de fiabilité

```bash
bash scripts/demo_panne.sh
```

À 1 000 messages/s pour laisser le temps d'observer un flux partiel, le script démarre deux projets Docker aux volumes distincts et compare le passage normal à un passage interrompu par SIGKILL. Il redémarre le worker sur l'ancien volume tandis que le simulateur poursuit la réception, attend la vidange de la file puis compare les fichiers JSON déterministes. Aucun volume n'est détruit automatiquement.

Le test a été **réellement exécuté en Python local** dans deux bases (hors conteneurs) : 8 419 acceptés, 238 doublons, 43 rejets et 200 pending étaient observés juste avant l'arrêt. Après reprise, les résultats et les cinq empreintes SHA-256 des événements, états transactionnels, fenêtres, alertes finales et statuts des messages étaient identiques. Les preuves sont dans [controle/preuve_panne/](controle/preuve_panne/). Les alertes provisoires observées par le moniteur peuvent dépendre du timing réel ; le contrôle compare les alertes déterministes calculées sur les données finales.

Un rejeu du même fichier est idempotent : aucun message brut supplémentaire grâce à (empreinte, ligne) ; les duplications internes d'event_id restent tracées.

## 6. Audit et reconstruction depuis le brut (B5)

La commande suivante reconstruit une base séparée à partir des octets stockés, même si le fichier JSONL original n'est plus disponible, en conservant le référentiel des services :

```bash
docker compose run --rm cli replay --target /state/reconstruit.db
docker compose run --rm cli --db /state/reconstruit.db report
```

Choisir un nouveau nom de base à chaque reconstruction ; aucune suppression de la base active. La commande recalcule la projection avec la version actuelle du code ; la reconstruction locale complète a également donné les mêmes résultats et empreintes. En production, prévoir la politique de conservation de cinq ans, archivage hors volume, sauvegardes testées et restauration, droits d'accès et traçabilité.

## 7. Bonus : rapprochement TMoney

Comparaison du montant des transactions ayant eu un succès TMoney (y compris ensuite remboursées) au relevé de succès opérateur, par identifiant :

| Catégorie | Transactions |
|---|---:|
| Plateforme, succès brut | 16 209 |
| Opérateur | 16 141 |
| Concordants (ID + montant) | 16 122 |
| Plateforme seule | 81 |
| Opérateur seul | 13 |
| Montant différent | 6 |
| Plusieurs lignes opérateur pour le même ID | 0 |

Chaque identifiant de l'union est classé dans une catégorie exclusive ; `report` reproduit ces compteurs. Les lignes opérateur seules doivent être investiguées plutôt que forcées dans l'état des transactions plateforme.

Le simulateur a rejoué les 81 126 lignes à 5 000/s en 16,23 secondes en local, puis en ~24 s sous Docker Compose sur cette machine ; le worker a drainé la file par lots sans backlog persistant. Il s'agit d'un test fonctionnel, pas d'un benchmark de capacité : une mesure sérieuse demanderait d'observer le backlog et le temps de vidange sur plusieurs passages, directement sur le serveur cible à 8 vCPU / 32 Go.

## 8. Tests et limites connues

```bash
docker compose run --rm cli query "SELECT count(*) AS transactions FROM transactions"
docker compose run --rm worker sh -c 'PYTHONPATH=src python -m unittest discover -s tests -v'
```

Le scénario a aussi été rejoué sous `docker compose up` (init, worker, moniteur) puis `docker compose run --rm simulateur`/`cli` : mêmes compteurs, mêmes empreintes SHA-256 qu'en local. Un point à surveiller selon l'installation Docker utilisée : l'écriture de `report --output` dans un dossier monté en bind peut mettre quelques secondes à apparaître côté hôte sur certaines configurations Windows/WSL2 ; les requêtes `cli query` restent la façon la plus directe de contrôler un résultat pendant un traitement.

Limites : instance mono-hôte, SQLite avec écrivain unique ; pas de haute disponibilité ni de sauvegarde automatisée ; rétention en volume sans purge ; scans historiques du moniteur à optimiser sur plusieurs mois ; aucune interface web nécessaire à l'énoncé, consultation via SQL/CSV et journaux. Les mécanismes de sécurité, archivage, supervision avancée et déploiement sur site doivent être complétés avant production.
