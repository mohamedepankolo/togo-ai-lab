# Exercice 1 — Pipeline batch incrémental de prix agricoles

## Objectif

Ingestion mensuelle fiable vers PostgreSQL, nettoyage des données, gestion des corrections et exposition analytique. La solution vise la reproductibilité et la simplicité d'exploitation, pas l'ajout de composants inutiles.

```mermaid
flowchart LR
  A[CSV inbox] --> B[Python : empreinte, lecture et validation]
  R[Référentiels marchés et unités] --> B
  B --> S[staging : lignes brutes]
  B --> Q[quarantaine : rejets]
  B --> C[core : versions valides]
  B --> J[Journal des fichiers]
  C --> V[Vues mensuelles et alertes]
```

Les quatre écritures concernant un fichier (journal, staging, quarantaine, core) appartiennent à une seule transaction PostgreSQL. Un verrou consultatif transactionnel sérialise les ingestions concurrentes. En cas d'erreur, tout le fichier est annulé puis le statut d'échec est enregistré à part.

## 1. Démarrage (Docker et Docker Compose)

Depuis la racine du dépôt :

```bash
cd exercice1
cp .env.example .env
```

Renseigner **POSTGRES_PASSWORD** dans le fichier `.env`, avec un mot de passe de votre choix. Ne pas committer ce fichier. La date de référence du jeu de test est le 16 décembre 2026 (`AS_OF_DATE`). En production, choisir une date de traitement adaptée.

Pour le premier dépôt :

```bash
cp ../donnees/exercice1_prix_marches/releves_prix_2026-10.csv inbox/
docker compose up
```

PostgreSQL démarre en premier, son healthcheck doit réussir avant que Python commence. L'ingestion se termine après les fichiers disponibles (processus batch, pas de boucle permanente). Le service DB reste actif. Dans un autre terminal, afficher le journal :

```bash
docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/controles.sql
```

Déposer novembre puis décembre successivement, exécuter après chaque copie :

```bash
cp ../donnees/exercice1_prix_marches/releves_prix_2026-11.csv inbox/
docker compose run --rm ingestion
docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/controles.sql

cp ../donnees/exercice1_prix_marches/releves_prix_2026-12.csv inbox/
docker compose run --rm ingestion
docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/controles.sql
```

Ou utiliser **`bash scripts/demo_incremente.sh`** depuis un inbox vide (projet Docker isolé, conserve les artefacts). Les commandes `cp` peuvent être remplacées par une copie manuelle sous Windows.

### Idempotence

Relancer `docker compose run --rm ingestion` sans nouveau fichier : aucun traitement. Copier ensuite octobre sous un autre nom :

```bash
cp inbox/releves_prix_2026-10.csv inbox/copie_octobre.csv
docker compose run --rm ingestion
```

Attendu : statut de log `ignore_deja_traite`, aucun nouveau journal réussi ni nouvelle version ; toujours 3 000 relevés. L'empreinte SHA-256 porte sur les octets, pas le nom.

### Arrêt et relance

`docker compose down` conserve le volume. Ne pas ajouter `-v` sauf pour supprimer volontairement les données du test. En cas d'erreur, corriger le fichier ou son infrastructure et relancer ; les empreintes en échec ne sont pas considérées comme traitées.

## 2. Nettoyage et modélisation

- Décodage UTF-8 (BOM compris), puis CP1252, puis ISO-8859-1. Détection du séparateur par `csv.Sniffer`, pas de branchement par mois.
- Dates ISO, jour/mois/année et mois français abrégés ; date métier future, impossible ou absente rejetée. `date_saisie` est un horodatage de version, distinct de la date métier : certains correctifs de décembre portent une saisie postérieure à la date du test et sont conservés comme fournis. L'horodatage de saisie doit être syntaxiquement valide.
- Codes marché sans espaces/tiret pour la recherche, valeur canonique issue du référentiel.
- Table explicite des synonymes de produits, insensible à la casse et aux accents. Aucun rapprochement approximatif avec des produits hors périmètre.
- Prix avec espaces, virgule décimale et suffixe FCFA ; EUR multiplié par 655,957. Division par quantité équivalente pour obtenir XOF/kg ou XOF/l. La règle générique `*` ne s'applique pas à l'huile (vendue au litre). Décimaux conservés à six chiffres après la virgule.
- Chaque ligne est conservée en staging (même un doublon), munie de son numéro d'enregistrement CSV, nom et empreinte de fichier ; numéro 2 pour la première ligne de données.
- Doublon exact détecté sur le dictionnaire brut des colonnes, y compris entre fichiers. Rejets tracés avec un motif principal déterministe (ordre des validations). Parmi les versions valides d'un identifiant, la plus récente par date_saisie gagne ; en cas d'égalité, la version déjà acquise reste. Un correctif invalide ne détruit pas le dernier relevé valide.
- Les dimensions dérivées sont : année, mois, semaine ISO, région du marché. Les tables et contraintes sont dans `sql/schema.sql`.

| Schéma | Tables / vues |
|---|---|
| staging | releves : brut JSONB, fichier, ligne, signature, statut |
| core | marches, conversions, releves, ingestion_fichiers, v_prix_mensuels, v_alertes_hausse, v_controle_fichiers |
| quarantaine | releves : ligne brute, motif et référence à staging |

### Règle d'aberrance

Après validation structurelle et normalisation des prix, calculer une médiane **nationale par produit et par mois de relevé** sur les versions (une par identifiant) disponibles dans les données déjà acceptées et le dépôt en cours. Rejeter un prix strictement supérieur à cinq fois cette médiane ou strictement inférieur à un cinquième. Pour la référence provisoire, la version la plus récente par date de saisie est utilisée ; aucun rejet de défaut structurel n'entre dans cette médiane. Le seuil symétrique sur un rapport évite la domination par les valeurs extrêmes, tout en laissant une marge pour les vraies variations.

Le seuil choisi est une décision métier et non une vérité universelle. Il faut le calibrer avec l'historique, examiner les petits groupes et surveiller la proportion de rejets. Une correction rejetée n'efface pas une ancienne valeur valide. Les rejets restent consultables pour révision.

### SQL analytique

`core.v_prix_mensuels` fournit une agrégation région × produit × année × mois, moyenne, médiane, nombre de relevés et variation du prix médian en %. `LAG` compare le mois précédent ; si le mois civil immédiatement précédent manque, la variation est NULL et non une fausse comparaison de périodes éloignées. La vue `core.v_alertes_hausse` retient strictement les variations supérieures à 15 %.

## 3. Chiffres de contrôle

Calculés sur les fichiers fournis, avec le code métier de `src/clean.py` et le contrôleur autonome :

```bash
docker compose run --rm ingestion python src/controls.py --data /data --as-of 2026-12-16
```

Le résultat brut est conservé dans `controle/calcul.txt`. Pour la validation PostgreSQL, les mêmes chiffres sont attendus avec `sql/controles.sql` après chaque dépôt.

| Dépôt | Lues | Acceptées | Rejetées | Doublons exacts | Insérées | Mises à jour | Obsolètes | Valides cumulés |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Octobre | 1 284 | 1 237 | 29 | 18 | 1 222 | 8 | 7 | 1 222 |
| Novembre | 1 230 | 1 172 | 40 | 18 | 1 172 | 0 | 0 | 2 394 |
| Décembre | 694 | 666 | 19 | 9 | 606 | 60 | 0 | 3 000 |
| **Total** | **3 208** | **3 075** | **88** | **45** | **3 000** | **68** | **7** | **3 000** |

Définitions : acceptées = insérées + mises à jour + versions valides obsolètes. Lues = acceptées + rejetées + doublons exacts. Les huit mises à jour d'octobre sont des corrections qui arrivent après leur version antérieure dans le fichier ; sept versions valides arrivent après une version plus récente. Novembre puis décembre restent indépendants du rejeu du même fichier.

| Motif principal | Oct. | Nov. | Déc. | Total |
|---|---:|---:|---:|---:|
| date_invalide | 9 | 8 | 1 | 18 |
| date_future | 1 | 4 | 2 | 7 |
| marche_inconnu | 2 | 10 | 5 | 17 |
| produit_hors_perimetre | 4 | 2 | 2 | 8 |
| unite_non_convertible | 2 | 2 | 0 | 4 |
| prix_invalide | 8 | 9 | 3 | 20 |
| prix_aberrant | 3 | 5 | 6 | 14 |
| **Total** | **29** | **40** | **19** | **88** |

Médiane **nationale du maïs après les trois dépôts**, pas moyenne des médianes régionales :

| Mois | Relevés de maïs valides | Médiane en XOF/kg |
|---|---:|---:|
| Octobre | 129 | 238,00 |
| Novembre | 124 | 222,05 |
| Décembre | 58 | 216,00 |

Décembre inclut les corrections des observations d'octobre/novembre lorsqu'elles portent une date de relevé antérieure. Le calcul national prend un poids égal pour chacun des relevés.

## 4. Réflexion

**Pourquoi SHA-256 plutôt que le nom ? Limite :** un fichier identique renommé reste identifiable, alors qu'un fichier différent portant le même nom doit être pris en compte. Une modification insignifiante des octets (encodage, ordre, fin de ligne) change l'empreinte ; d'où la déduplication en plus par ligne et identifiant/version. Une collision SHA-256 reste théoriquement possible.

**Fichiers horaires de plusieurs millions de lignes :** traiter en streaming vers des tables temporaires avec COPY par lots, validation ensembliste SQL, éviter de charger l'intégralité de core en RAM, indexer les clés, évaluer la partition par date et conserver les fichiers en stockage objet local. Le journal transactionnel conserve l'identité du dépôt. Orchestration et files durables deviennent pertinentes avec plusieurs producteurs/consommateurs ; mesurer d'abord les délais et ressources.

**La règle d'aberrance peut-elle rejeter un vrai choc ?** Oui : une pénurie localisée peut faire dépasser le seuil. Ne pas effacer les données brutes. Utiliser une quarantaine révisable, un seuil par produit/région/saison et un processus de validation humaine. Suivre les anomalies groupées et comparer aux observations de terrain.

## 5. Tests et limites

Tests des fonctions de nettoyage (bonus) :

```bash
docker compose run --rm -e PYTHONPATH=/app/src ingestion python -m pytest -q tests
```

Le scénario complet a été rejoué de bout en bout sous `docker compose up`, healthcheck compris : dépôt d'octobre, puis novembre et décembre via `docker compose run --rm ingestion`, lecture du journal avec `sql/controles.sql`, test du fichier renommé. Les chiffres du tableau ci-dessus sont ceux sortis de PostgreSQL, pas d'un calcul hors base.

Limites : taille RAM proportionnelle aux fichiers et relevés déjà chargés ; le lot doit être déposé complètement avant ingestion (copie atomique / renommage final recommandé) ; corrections anciennes invalides conservées en quarantaine ; pas de partitionnement, dbt ni dashboard, qui sont des bonus non nécessaires au périmètre.
