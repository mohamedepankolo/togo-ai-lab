# Test pratique Data Engineer 2026 — Togo Data Lab

Corrigé des deux exercices du sujet, un dossier par exercice.

| Exercice | Pondération | Contenu |
|---|---:|---|
| [1 — Prix des marchés agricoles](exercice1/README.md) | 40 % | Python, PostgreSQL, Docker : chargement incrémental, contrôles, vues analytiques |
| [2 — Paiements des e-services](exercice2/README.md) | 60 % | Python, SQLite WAL : simulateur, déduplication, état des transactions, alertes |

## Arborescence

```text
.
├── README.md
├── .gitignore
├── donnees/                  # Données fournies avec le sujet
│   ├── exercice1_prix_marches/
│   └── exercice2_paiements_eservices/
├── exercice1/
│   ├── README.md, DECISIONS.md
│   ├── Dockerfile, docker-compose.yml, .env.example, requirements.txt
│   ├── src/                  # Nettoyage, ingestion, contrôle
│   ├── sql/                  # Schéma, vues, requêtes de contrôle
│   ├── scripts/              # Démo du dépôt incrémental
│   ├── tests/
│   ├── inbox/                # Dossier surveillé (vide au dépôt)
│   └── controle/             # Trace des chiffres de contrôle
└── exercice2/
    ├── README.md, ARCHITECTURE.md, DECISIONS.md
    ├── Dockerfile, docker-compose.yml
    ├── src/                  # Simulateur, worker, schéma SQL
    ├── scripts/              # Démo de panne/reprise
    ├── tests/
    └── controle/             # Chiffres de contrôle et preuve de reprise
```

## Exécution

Chaque exercice se démarre indépendamment avec `docker compose up` depuis son dossier ; voir son propre README pour la procédure complète, les commandes et les chiffres attendus. Seuls Docker et Docker Compose sont nécessaires sur la machine d'évaluation.
