#!/usr/bin/env bash
# Depuis exercice1 : préparez .env puis lancez ce script sur un inbox vide.
set -euo pipefail
cd "$(dirname "$0")/.."
if compgen -G 'inbox/*.csv' >/dev/null; then
  echo "L'inbox doit être vide pour cette démonstration." >&2; exit 1
fi
project="tdl_batch_demo_$(date +%s)"
compose=(docker compose -p "$project")
echo "Projet isolé : $project"
"${compose[@]}" up -d db
inspect() {
 "${compose[@]}" exec -T db sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/controles.sql
}
for month in 10 11 12; do
  file="releves_prix_2026-${month}.csv"
  cp "../donnees/exercice1_prix_marches/$file" "inbox/$file"
  "${compose[@]}" run --rm ingestion
  echo "=== Après le dépôt : $file ==="
  inspect
done
echo "=== Rejeu et renommage : aucun changement métier attendu ==="
cp inbox/releves_prix_2026-10.csv inbox/copie_octobre.csv
"${compose[@]}" run --rm ingestion
inspect
echo "Les fichiers et le volume sont conservés pour inspection. Nettoyage manuel : docker compose -p $project down -v (destructif pour ce volume de démonstration)."
