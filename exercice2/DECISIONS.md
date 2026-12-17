# Décisions techniques — exercice 2

| Option retenue | Alternative écartée | Pourquoi |
|---|---|---|
| SQLite WAL, FULL, file brute intégrée et worker Python | Kafka + Flink + base analytique | 80 000 messages/mois, un hôte, équipe de deux. Pas de cluster à exploiter. Migration documentée si besoin de concurrence/HA ou volume plus élevé. |
| Point d'entrée durable par insertion de lots | Un script monolithique qui lit le fichier directement en mémoire | Sépare émission et traitement ; arrêt du worker n'arrête pas la réception. La vraie API réseau est hors PoC. |
| Identité durable du transport (sha256, ligne) + PK event_id | Déduplication volatile ou seulement hash du payload | Préserve doublons de source pour audit et évite un effet métier répété même après redémarrage. |
| BLOB exact de chaque ligne, même vide ou JSON null | Filtrer les lignes invalides dans le simulateur | B6, audit et capacité de retraitement sans dépendre du fichier source. |
| Conversion stricte montant entier XOF, UTC, mapping v1/v2 | Float ou traiter les formats séparément | Conservation de l'exactitude monétaire, modèle stable, canal carte unifié. |
| Région nullable ; état récupère dernière région connue | Rejeter tous les événements à région absente | 3 843 événements canoniques sans région, l'état et les encaissements restent exploitables ; ne pas inventer la région. |
| Montant du succès pour l'encaissement, flag écart initié/réussi | Écarter les montants différents ou utiliser tarif référentiel | Le montant encaissé est celui effectivement déclaré réussi ; l'écart n'est pas caché et doit être rapproché. |
| Dernier événement par temps métier (priorité déterministe si égalité) | Dernier reçu | Les événements désordonnés et retards ne font pas régresser à tort l'état. |
| Statut transactionnel et projection dans le même commit | Acknowledge avant calcul, opérations non atomiques | Évite perte et double application lors de l'arrêt. |
| Fenêtres 15 min fixes UTC pour B1 + glissantes pour B2 | Seulement fenêtres fixes en fin de période | Évite d'attendre la fermeture d'une fenêtre et réduit effet de bord. |
| Recalcul des fenêtres via vues, moniteur toutes les 15 s | Watermark et rejet des événements trop tardifs | Pour un mois et volumes actuels, exactitude et simplicité ; à grande échelle matérialisation/incrémental nécessaires. |
| Conservation des alertes provisoires, statut actif/inactif | Jamais corriger une alerte qui change après événement tardif | Audit des alertes observées et cohérence des résultats historiques finaux. |
| Reconstruction dans une nouvelle base depuis raw_messages | Remise à zéro destructive de la base active | B5, comparaison auditable et correction sans perdre l'état courant. |
| SIGKILL + comparaison des empreintes des résultats | Seulement vérifier le nombre de messages | Vérifie aussi les valeurs, les états et les alertes, pas seulement l'absence de crash visible. |
| Rapprochement TMoney sur succès brut | Comparer au total net seulement | Le relevé opérateur contient les opérations réussies ; un paiement ensuite remboursé reste une opération réussie à rapprocher. |
