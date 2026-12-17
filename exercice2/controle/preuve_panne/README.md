# Preuve locale de reprise

Le même fichier de 81 126 lignes a été injecté deux fois à un débit cible de 5 000 lignes/s dans deux bases SQLite distinctes, depuis Python local. Lors du second essai, le processus worker a été arrêté avec SIGKILL après le relevé de compteurs dans avant_panne.json, tandis que le simulateur continuait. Il a été redémarré sur la même base, puis le backlog a été vidé.

Les fichiers reference.json et apres_panne.json sont identiques (diff sans différences après mise en ordre déterministe des catégories). Les sommes, états, alertes et cinq empreintes SHA-256 coïncident. Les timestamps techniques d'observation du moniteur et de traitement sont volontairement exclus des empreintes.

Cette preuve a été exécutée hors conteneurs (Docker absent). Le script de démonstration Docker reproduit le scénario sur la machine cible ; son exécution sous Docker n'est pas revendiquée ici.
