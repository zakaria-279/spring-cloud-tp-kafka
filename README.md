# TP Kafka : communication asynchrone avec Apache Kafka

Une API Spring Boot publie des commandes dans un topic Kafka. Deux groupes de consommateurs
les traitent ensuite, chacun de son côté : la gestion du stock et l'envoi des mails.

## Architecture

```mermaid
flowchart LR
    C[Client HTTP] --> A[CommandeController]
    A --> P[CommandeProducer]
    P -- "clé : id de la commande" --> T
    subgraph T[Topic commandes]
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
    end
    T --> G1
    T --> G2
    subgraph G1[stock-group]
        S1[Stock 1]
        S2[Stock 2]
    end
    subgraph G2[mail-group]
        M[Mail]
    end
```

- **Partition** : une même clé va toujours dans la même partition, donc ses messages sont lus dans l'ordre.
- **Même groupe** : les partitions sont partagées, chaque commande est traitée une fois par le stock.
- **Groupes différents** : chaque groupe reçoit toutes les commandes.
- **Offset** : position de lecture d'un groupe dans une partition, conservée par Kafka.

## Technologies

Java 17, Spring Boot 4.1.3, Spring Kafka, Confluent Kafka et ZooKeeper 7.5.0 (Docker), Jackson.

## Structure

| Classe | Rôle |
|---|---|
| `config/KafkaTopicConfig` | Création du topic `commandes` avec 3 partitions |
| `model/Commande` | Message échangé |
| `producer/CommandeProducer` | Publication, avec l'identifiant comme clé |
| `consumer/StockConsumer` | Deux consommateurs du groupe `stock-group` |
| `consumer/MailConsumer` | Consommateur du groupe `mail-group` |
| `controller/CommandeController` | API REST |

## Lancement

1. Démarrer ZooKeeper et Kafka :

   ```powershell
   docker compose up -d
   ```

2. Lancer `SpringCloudTpKafkaApplication` depuis l'IDE. L'API écoute sur le port 8082 et Kafka sur le port 9094.

Pour tout arrêter : `docker compose stop`.

## API

`POST /commandes`

```json
{"id": "CMD-001", "produit": "PC Portable", "quantite": 2}
```

Réponse : `202 Accepted`. Le traitement se fait ensuite.

## Tests fonctionnels

```powershell
powershell -ExecutionPolicy Bypass -File .\tests.ps1
```

### 1. Topic

Le topic `commandes` possède 3 partitions.

![Topic](screens/01-topic.png)

### 2. Publish/subscribe

Une commande publiée une seule fois est reçue par le stock et par le mail.

![Publish/subscribe](screens/02-publish-subscribe.png)

### 3. Répartition de la charge

Neuf commandes sont réparties entre les deux consommateurs du stock, selon leurs partitions.

![Répartition](screens/03-load-balancing.png)

### 4. Clé et partition

Trois messages avec la même clé arrivent dans la même partition, dans l'ordre d'envoi.

![Clé](screens/04-cle-partition.png)

### 5. Groupes et offsets

Chaque groupe a ses propres offsets. Un `LAG` à 0 signifie que tout a été lu.

![Groupes](screens/05-groupes-offsets.png)

### 6. Rétention

Contrairement à une queue JMS, Kafka garde les messages après leur lecture.

![Rétention](screens/06-retention.png)
