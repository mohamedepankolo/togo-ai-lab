# Architecture — suivi des paiements en quasi temps réel

## Architecture retenue

Un pipeline mono-hôte, avec Python et SQLite en mode WAL (`journal_mode=WAL`, `synchronous=FULL`). Le **journal durable des messages reçus est également la file de travail**. Pour ce PoC, le point d'entrée est la fonction d'insertion par lots du simulateur. L'absence de broker et de cluster réduit les coûts d'exploitation. Les traitements peuvent redémarrer indépendamment.

```mermaid
flowchart LR
  A[Fichier JSONL ordre d'arrivée] --> B[Simulateur débit réglable]
  B -->|Commit puis acquittement| R[(SQLite raw_messages)]
  R -->|Messages pending| W[Worker Python]
  W -->|Même transaction ACID| E[(events canoniques)]
  W -->|Même transaction ACID| T[(transactions courantes)]
  W -->|Statut et motif| R
  R --> Q[V_quarantaine]
  T --> V[V_indicateurs_15min]
  T --> AL[V_alertes glissantes]
  AL --> M[Moniteur toutes les 15 s]
  M --> AU[(alertes_observees)]
  R --> RE[Reconstruction dans une nouvelle base]
```

Un volume Docker local `state` porte le fichier de base, son WAL et ses métadonnées. Le service `init` installe le schéma et le référentiel avant que worker, simulateur ou moniteur ne commencent. Les services CLI sont lancés à la demande.

### Composants

| Composant | Rôle |
|---|---|
| Simulateur | Lit les octets dans l'ordre d'arrivée, y compris lignes vides/tronquées, limite le débit, écrit durablement par petits lots. |
| raw_messages | Journal brut append-only pour le payload : clé unique source_sha + line_no, statut de traitement et motif éventuel. |
| Worker | Lit les messages pending, normalise v1/v2, déduplique event_id, reconstruit les transactions concernées, maintient l'état, valide le lot atomiquement. |
| events / transactions | Événement canonique, état et faits par transaction, anomalies de montant, région éventuellement récupérée d'un autre événement. |
| Vues SQL | Indicateurs par fenêtre de 15 minutes et alertes glissantes, corrigés par les arrivées tardives. |
| Moniteur | Interroge B2 toutes les 15 secondes et persiste les signaux observés, y compris ceux ensuite rétractés suite à une correction. |
| CLI | Contrôles chiffrés, interrogation SQL en lecture seule, reconstruction depuis le journal, vérification du backlog. |

## Couverture B1 – B6

| Besoin | Mise en œuvre | Réserve |
|---|---|---|
| B1 : encaissements à moins de 5 min | Projection à chaque lot, vue consultable immédiatement après commit par service/canal, fenêtre 15 min | Objectif à partir de la réception ; aucun système ne peut afficher un paiement non encore émis. |
| B2 : dégradation canal | Fenêtre glissante de 15 minutes par canal, au moins 10 transactions terminées, échecs > 40 %, consultation SQL et moniteur périodique | La détection dépend de l'arrivée d'au moins 10 fins de transaction et des événements reçus. Un début de dégradation sans trafic suffisant ne peut être garanti en 5 min. |
| B3 : pas de perte / doublon lors d'un arrêt de processus | Accusé après commit durable ; déduplication persistante ; mise à jour de projection et statut brut dans transaction ACID. Test SIGKILL et comparaison des cinq empreintes | Pas de haute disponibilité matérielle : panne disque/site nécessite sauvegarde indépendante, réplication et procédure de restauration. |
| B4 : état des transactions | Recalcul par temps métier + départage déterministe ; corrections par événement tardif ; indicateur de montant incohérent | Une information absente du flux ne peut être reconstituée à coup sûr. |
| B5 : audit 5 ans / rejeu | Payload original BLOB conservé sans purge automatique, identifiants et statut. Commande replay reconstruisant une nouvelle base depuis le brut | Politique opérationnelle de rétention de 5 ans, archivage et rotation de sauvegardes à mettre en place ; le PoC n'a pas cinq années d'exécution ni réplication. |
| B6 : non-conformes isolés | Statut rejete, motif et vue v_quarantaine avec numéro de ligne, source et octets conservés | Les catégories de rejet sont définies explicitement ; les champs optionnels ne provoquent pas de perte d'événements utiles. |

## Comparaison des architectures

| Critère | SQLite WAL + Python (retenue) | PostgreSQL + file durable SQL | Kafka/Redpanda + traitement streaming + base analytique |
|---|---|---|---|
| B1 / B2 | Vues mises à jour à chaque commit, moniteur 15 s | Idem, meilleur parallélisme et SQL serveur | Très adapté au temps réel et fenêtres, mais davantage de composants |
| B3 / B4 | ACID mono-hôte, déduplication PK, transactions reconstruites | ACID serveur, concurrence et réplication possibles | Broker durable, offsets, idempotence du sink toujours nécessaire |
| B5 / B6 | Brut conservé en BLOB et rejouable ; quarantaine en SQL | Tables/partitions, archivage et sauvegarde | Topics de rétention/archivage et DLQ, coût stockage |
| Équipe de 2 personnes | Très faible complexité ; une DB, scripts simples | Modérée : administration PostgreSQL et sauvegardes | Élevée : brokers, partitions, consumer groups, monitor, sink |
| Arrêt d'un worker | Pending conservé, rollback, reprise | Mêmes propriétés ; plusieurs workers possibles | Relecture après offset ; risque de doublon au sink sans transactions/idempotence |
| Coût 8 vCPU / 32 Go | Léger ; un seul écrivain ; disque SSD recommandé | Plus de RAM/processus, réaliste sur un serveur | Déploiement mono-hôte possible, mais cluster de production et RAM supplémentaires |
| 2028 (4 millions événements/mois, pics 300/s) | Débit plausible par lots sur SSD, non garanti ; mesurer et surveiller verrous | Cible d'évolution privilégiée, bon compromis | Solution adaptée si plusieurs consommateurs indépendants, volumes continus ou haute disponibilité exigée |

SQLite n'est pas retenu comme supérieur à PostgreSQL ou Kafka dans l'absolu, mais comme la combinaison qui minimise le nombre de composants pour ce PoC mono-hôte, déjà performante sur les volumes testés. Plusieurs processus tournent en parallèle mais partagent une seule base, donc un seul verrou d'écriture à la fois.

### Dimensionnement et seuil d'évolution

80 000 événements/mois aujourd'hui, 4 000 000/mois en 2028 : moyenne approximative 1,54 événement/s, mais pics jusqu'à 300/s. Les pics, pas la moyenne, déterminent le backlog et la latence.

Le JSONL fourni occupe environ 25 Mo pour un mois. À 50 fois ce volume et taille de message stable : environ 1,25 Go de brut/mois, soit 75 Go sur cinq ans au rythme 2028 — index, projections, WAL et marge non comptés, et sans tenir compte d'une éventuelle base complète plus large. En production il faudra des disques redondants, un stockage d'archives et des sauvegardes vérifiées.

Les signaux à mesurer en priorité : profondeur de la file pending, temps de traitement par lot, durée des requêtes. Des pistes de seuils pour envisager une migration vers PostgreSQL (à valider par tests de charge plutôt qu'à appliquer tels quels) : retard persistant au-delà de 60 s sous 300 événements/s, concurrence d'écriture bloquante, scan d'alertes historique qui approche l'intervalle de polling, ou besoin de plusieurs lecteurs/écrivains sur des machines distinctes. Partitionner par période et maintenir des agrégats incrémentaux avant d'en arriver là. Kafka (Apache 2.0) viendrait ensuite, si plusieurs flux indépendants ou un replay massif distribué dépassent ce que la file SQL peut absorber.

## Garantie de livraison

De bout en bout, le PoC accepte un transport **au moins une fois avec effet idempotent** :
- le simulateur peut relancer le même fichier ; (sha256 du contenu, numéro de ligne) rend la réception idempotente, même sous un autre nom ;
- après commit SQLite durable, le message est en attente ou traité ; une panne avant le commit fait annuler le lot, donc le simulateur doit le rejouer ;
- le worker peut lire un lot plusieurs fois après rollback, mais le PK event_id et la transaction englobant événement, projection et statut garantissent un seul effet métier par événement reçu ;
- le journal brut conserve les doublons distincts du fichier et les rejets. Une collision d'identifiant à contenu canonique différent est isolée ;
- le moniteur conserve également un journal des signaux observés. Des événements tardifs peuvent rétracter un signal provisoire ; les vues finales sont déterministes.

Ça reste un « exactly-once » applicatif obtenu par idempotence, pas une garantie réseau tous pannes confondues : l'acquittement correspond au commit local, et le test de fiabilité couvre une panne de processus, pas une panne disque ou réseau. Une API de production devrait acquitter après écriture durable, demander aux producteurs de réessayer sans changer les identifiants, et ajouter contrôle d'accès et réplication.

## Sécurité et exploitation

Le PoC est local et sans port public, sur des données fictives. À prévoir avant une mise en production : authentification de l'API d'ingestion, chiffrement réseau/disque, accès en lecture restreint, séparation des rôles, journalisation des accès, sauvegardes SQLite cohérentes (API backup plutôt que copie d'une base ouverte), procédure de restauration testée, et vérification effective de la rétention à 5 ans. Rien de tout cela n'est implémenté ici.
