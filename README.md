Analyse Technique : Flux d'Intégration CDC Kafka Haute Fiabilité
Ce document détaille la conception et l'implémentation d'un système de consommation Kafka sur-mesure pour le Change Data
Capture (CDC), remplaçant les mécanismes d'agrégation standards par un contrôle manuel des offsets et une réconciliation
atomique des états.

1. Le Problème : Les limites de l'agrégateur standard
   Dans un flux CDC basé sur des Vues Matérialisées (MV), une mise à jour (`UPDATE`) est souvent émise sous la forme
   d'un couple de messages :
   BEFORE (`op_val = 0`) : L'état de la ligne avant modification (Delete technique).
   AFTER (`op_val = 1`) : L'état de la ligne après modification (Insert technique).
   Pourquoi l'agrégateur standard de Spring Integration est risqué :
   Risque de Timeout : Si le message `AFTER` arrive avec du retard, l'agrégateur expire et libère un message partiel.
   Complexité de l'état : L'agrégateur nécessite un `MessageStore` (souvent en base de données) pour survivre aux
   redémarrages.
   Gestion des 'Superseded' : Si une nouvelle mise à jour arrive pour la même clé avant que la précédente ne soit
   agrégée, l'ordre des versions peut devenir complexe à gérer.
2. La Solution : Le "Smart Polling" avec Seek Manuel
   L'approche choisie déporte la logique de complétude au niveau du Polling (la lecture). Au lieu d'accepter tout ce que
   Kafka donne et d'essayer de réparer ensuite, on s'assure que ce qui sort du `MessageSource` est déjà cohérent.
   Concepts clés :
   Consolidation In-Memory : Utilisation d'une `LinkedHashMap` par batch pour fusionner les `BEFORE` et `AFTER` d'une
   même clé.
   Seek Stratégique : Si le dernier message d'un batch est un `op_val = 0`, on recule le curseur Kafka (`seek`) pour ne
   pas couper la paire.
   Micro-Polling (Peek) : Une tentative de lecture ultra-rapide (50ms) pour récupérer un `AFTER` timide avant de décider
   de reculer.
   Sécurité Anti-Livelock : Un compteur de tentatives pour éviter de boucler à l'infini sur un message `BEFORE` qui
   n'aurait jamais d' `AFTER`.
3. Architecture du Composant `OrderCdcMessageSource`
   Logique de réception (`doReceive`)
   Poll principal : Récupération d'un lot de records.
   Analyse de fin de lot :
   Si le dernier record est un `op_val = 0`.
   Tentative de micro-poll pour compléter la paire.
   Si échec, `consumer.seek()` sur l'offset du `0` et réduction de la limite de traitement.
   Consolidation :
    ```java
    consolidated.computeIfAbsent(notif.getId(), OrderIntegrationPayload::new).addNotif(notif);
    ```

Acknowledgment Manuel : L'offset n'est validé (`commitSync`) que pour les messages réellement inclus dans le payload
consolidé.

4. Détails de Configuration
   Sérialisation & Confiance (Trusted Packages)
   Le passage à une désérialisation JSON typée nécessite :
   Jackson Databind dans le classpath.
   Trusted Packages : Autoriser explicitement les packages de modèles via `spring.json.trusted.packages`.
   Instanciation Manuelle : Passer les instances de `JsonSerializer`/`JsonDeserializer` aux factories pour éviter les
   erreurs d'instanciation de classes abstraites.
   Paramétrage du Consumer
   `ENABLE_AUTO_COMMIT_CONFIG = false` : Indispensable car c'est le flux d'intégration qui décide quand le message est "
   traité".
   `AUTO_OFFSET_RESET_CONFIG = earliest` : Pour ne rien rater au premier démarrage.
5. Pourquoi ça "marche" ?
   Fiabilité (At-Least-Once) : Si le service métier plante, le `commitSync` n'est jamais appelé. Au prochain
   redémarrage, on reprend exactement là où on en était.
   Performance : Pas de base de données intermédiaire (staging table). Tout se passe en mémoire vive pendant le transit.
   Ordre Garanti : Le polling séquentiel sur une partition Kafka garantit que l'ordre chronologique des événements pour
   une commande est respecté.
   Simplicité Métier : Le service de destination reçoit un objet `OrderIntegrationPayload` propre avec les champs
   `before` et `after` déjà settés.

---
Analyse rédigée pour le projet Kafka Custom Integration Poller.