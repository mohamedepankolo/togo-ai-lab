#!/usr/bin/env bash
# Deux volumes distincts, même input et même débit. Ne détruit pas les projets.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results
stamp=$(date +%s)
base="tdl_reference_$stamp"
fault="tdl_panne_$stamp"
echo "Projets : $base et $fault"
docker compose -p "$base" up -d
docker compose -p "$base" run --rm simulateur python src/pipeline.py simulate --rate 1000
docker compose -p "$base" run --rm cli wait --timeout 300
docker compose -p "$base" run --rm -T cli report > results/reference.json

docker compose -p "$fault" up -d
docker compose -p "$fault" run --rm simulateur python src/pipeline.py simulate --rate 1000 &
sim=$!
# Attendre qu'une partie du flux soit effectivement traitée avant SIGKILL.
ready=0
for attempt in $(seq 1 30); do
  check=$(docker compose -p "$fault" exec -T worker python src/pipeline.py query     "SELECT CASE WHEN count(*)>0 AND count(*)<81126 AND sum(statut<>'pending')>0 THEN 1 ELSE 0 END AS en_cours FROM raw_messages")
  if grep -q '"en_cours": 1' <<< "$check"; then ready=1; break; fi
  sleep 0.5
done
if [ "$ready" != 1 ]; then echo "Impossible de confirmer un flux partiel ; relancer avec un débit plus bas." >&2; exit 1; fi
docker compose -p "$fault" exec -T worker python src/pipeline.py query "SELECT statut,count(*) n FROM raw_messages GROUP BY statut" > results/avant_panne.json
docker compose -p "$fault" kill -s SIGKILL worker
sleep 2
docker compose -p "$fault" start worker
wait "$sim"
docker compose -p "$fault" run --rm cli wait --timeout 300
docker compose -p "$fault" run --rm -T cli report > results/panne.json
diff -u results/reference.json results/panne.json
echo "SUCCES : contrôles et empreintes des cinq projections identiques."
echo "Volumes conservés. Arrêter avec : docker compose -p $base down et docker compose -p $fault down"
