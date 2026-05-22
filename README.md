# Communication Asynchrone Spring Boot + Kafka

Ce projet démontre une architecture de microservices utilisant **Spring Boot** et **Apache Kafka** pour implémenter une communication asynchrone entre services. Le projet se compose de deux services principaux qui échangent des messages via des topics Kafka.

## 📋 Table des matières

- [Architecture du projet](#architecture-du-projet)
- [Prérequis](#prérequis)
- [Technologies utilisées](#technologies-utilisées)
- [Structure du projet](#structure-du-projet)
- [Installation et configuration](#installation-et-configuration)
- [Démarrage des services](#démarrage-des-services)
- [Fonctionnement](#fonctionnement)
- [API et Endpoints](#api-et-endpoints)
- [Configuration Kafka](#configuration-kafka)
- [Monitoring avec Kafka UI](#monitoring-avec-kafka-ui)
- [Tests](#tests)
- [Dépannage](#dépannage)

## 🏗️ Architecture du projet

```
┌─────────────────┐         Kafka Topics         ┌─────────────────────┐
│  Order Service  │ ──────────────────────────> │ Notification Service │
│  (Producer)     │   order-placed              │  (Consumer)          │
│                 │   order-placed-email        │                     │
└─────────────────┘                             └─────────────────────┘
        │                                                │
        │                                                │
        └────────────────────────────────────────────────┘
                           Kafka Cluster
```

### Services

1. **Order Service** (Port 8080)
   - Producteur de messages Kafka
   - Génère des commandes automatiquement toutes les 2 secondes
   - Envoie des notifications de commandes aux topics Kafka

2. **Notification Service** (Port 8081)
   - Consommateur de messages Kafka
   - Écoute les topics pour recevoir les commandes
   - Traite les notifications de commandes

## 🔧 Prérequis

- **Java 21** ou supérieur
- **Maven 3.8+** ou utilisez le wrapper Maven inclus (`mvnw`)
- **Docker** et **Docker Compose** pour l'infrastructure Kafka
- **8 Go de RAM** minimum recommandé

## 🛠️ Technologies utilisées

### Backend
- **Spring Boot 4.0.6** - Framework d'application
- **Spring Kafka** - Intégration Apache Kafka
- **Spring Web MVC** - Framework web
- **Lombok** - Réduction du code boilerplate

### Infrastructure
- **Apache Kafka 7.5.0** - Système de messagerie distribué
- **Zookeeper** - Coordination des services Kafka
- **Kafka UI** - Interface web pour monitoring Kafka
- **Confluent Schema Registry** - Gestion des schémas Avro

### Build Tools
- **Maven** - Gestion des dépendances et build
- **Spring Boot Maven Plugin** - Packaging des applications

## 📁 Structure du projet

```
asynchrone communication spring+kafka/
├── order-service/                      # Service de gestion des commandes
│   ├── src/
│   │   ├── main/
│   │   │   ├── java/com/elz/
│   │   │   │   ├── event/
│   │   │   │   │   └── OrderNotification.java
│   │   │   │   ├── order_service/
│   │   │   │   │   ├── OrderServiceApplication.java
│   │   │   │   │   └── service/
│   │   │   │   │       └── OrderService.java
│   │   │   └── resources/
│   │   │       └── application.properties
│   │   └── test/
│   ├── docker-compose.yml              # Configuration Docker Kafka
│   ├── pom.xml
│   └── mvnw, mvnw.cmd                  # Wrapper Maven
│
└── notification-service/               # Service de notifications
    ├── src/
    │   ├── main/
    │   │   ├── java/com/elz/
    │   │   │   ├── event/
    │   │   │   │   └── OrderNotification.java
    │   │   │   ├── notification_service/
    │   │   │   │   ├── NotificationServiceApplication.java
    │   │   │   │   └── service/
    │   │   │   │       └── NotificationService.java
    │   │   └── resources/
    │   │       └── application.properties
    │   └── test/
    ├── pom.xml
    └── mvnw, mvnw.cmd                  # Wrapper Maven
```

## 🚀 Installation et configuration

### 1. Cloner le projet

```bash
git clone <repository-url>
cd "asynchrone communication spring+kafka"
```

### 2. Démarrer l'infrastructure Kafka

Depuis le répertoire `order-service`:

```bash
cd order-service
docker-compose up -d
```

Cela va démarrer:
- **Zookeeper** sur le port 2181
- **Kafka Broker** sur le port 9092
- **Kafka UI** sur le port 8084
- **Schema Registry** sur le port 8083

Vérifiez que tous les conteneurs sont en cours d'exécution:

```bash
docker-compose ps
```

### 3. Compiler les services

```bash
# Pour order-service
cd order-service
./mvnw clean install

# Pour notification-service
cd ../notification-service
./mvnw clean install
```

Sur Windows, utilisez `mvnw.cmd` au lieu de `./mvnw`.

## ▶️ Démarrage des services

### Option 1: Démarrage avec Maven

**Terminal 1 - Order Service:**
```bash
cd order-service
./mvnw spring-boot:run
```

**Terminal 2 - Notification Service:**
```bash
cd notification-service
./mvnw spring-boot:run
```

### Option 2: Démarrage avec JAR

```bash
# Compiler les JARs
cd order-service
./mvnw clean package

cd ../notification-service
./mvnw clean package

# Démarrer les services
java -jar order-service/target/order-service-0.0.1-SNAPSHOT.jar
java -jar notification-service/target/notification-service-0.0.1-SNAPSHOT.jar
```

### Option 3: Démarrage avec IDE

Importez les deux projets Maven dans votre IDE (IntelliJ IDEA, Eclipse, VS Code) et lancez les classes principales:
- `OrderServiceApplication` (order-service)
- `NotificationServiceApplication` (notification-service)

## 🔄 Fonctionnement

### Flux de messages

1. **Order Service** génère automatiquement une commande toutes les 2 secondes via une tâche planifiée (`@Scheduled`)
2. Un ID de commande unique est généré avec `UUID.randomUUID()`
3. Le service envoie deux messages à Kafka:
   - **Topic "order-placed"**: Message simple contenant l'ID de commande (String)
   - **Topic "order-placed-email"**: Message JSON complet avec les détails de la commande (OrderNotification)
4. **Notification Service** consomme les messages des deux topics via `@KafkaListener`
5. Les notifications sont traitées et logguées dans la console

### OrderNotification (Objet de commande)

```java
public class OrderNotification {
    private String orderId;        // ID unique de la commande
    private String userId;         // ID de l'utilisateur
    private String productName;    // Nom du produit
    private int quantity;          // Quantité commandée
    private double price;          // Prix unitaire
    private String orderStatus;    // Statut de la commande
}
```

## 🌐 API et Endpoints

### Order Service
- **Port**: 8080 (par défaut)
- **Endpoints**: Aucun endpoint REST exposé (service producteur uniquement)

### Notification Service
- **Port**: 8081 (configuré dans application.properties)
- **Endpoints**: Aucun endpoint REST exposé (service consommateur uniquement)

### Kafka UI
- **URL**: http://localhost:8084
- **Fonctionnalités**:
  - Visualisation des topics
  - Consultation des messages
  - Monitoring des consommateurs
  - Gestion des schémas

## ⚙️ Configuration Kafka

### Order Service (application.properties)

```properties
spring.application.name=order-service

# Configuration Kafka Producer
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.template.default-topic=order-placed
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer
```

### Notification Service (application.properties)

```properties
spring.application.name=notification-service
server.port=8081

# Configuration Kafka Consumer
spring.kafka.bootstrap-server=localhost:9092
spring.kafka.consumer.groupe-id=notification-service
spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer
spring.kafka.consumer.properties.spring.json.trusted.packages=com.elz.event
```

### Topics Kafka

| Topic | Type de message | Producteur | Consommateur |
|-------|----------------|------------|--------------|
| order-placed | String (orderId) | OrderService | NotificationService |
| order-placed-email | JSON (OrderNotification) | OrderService | NotificationService |

## 📊 Monitoring avec Kafka UI

Accédez à **http://localhost:8084** pour:

1. **Visualiser les topics**: Voir les topics créés automatiquement
2. **Consulter les messages**: Lire les messages envoyés et consommés
3. **Monitorer les consommateurs**: Voir les groupes de consommateurs et leurs offsets
4. **Voir les partitions**: Consulter l'état des partitions Kafka

### Navigation dans Kafka UI

1. Ouvrez http://localhost:8084
2. Sélectionnez le cluster "local"
3. Allez dans l'onglet "Topics"
4. Cliquez sur "order-placed" ou "order-placed-email"
5. Visualisez les messages en temps réel

## 🧪 Tests

### Exécuter les tests unitaires

```bash
# Order Service
cd order-service
./mvnw test

# Notification Service
cd notification-service
./mvnw test
```

### Tests d'intégration Kafka

Les projets incluent les dépendances de test:
- `spring-boot-starter-kafka-test`
- `spring-boot-starter-webmvc-test`

## 🔍 Dépannage

### Problèmes courants

#### 1. Kafka ne démarre pas
```bash
# Vérifier les logs Docker
docker-compose logs kafka-broker

# Redémarrer les conteneurs
docker-compose down
docker-compose up -d
```

#### 2. Les services ne se connectent pas à Kafka
- Vérifiez que Kafka est démarré: `docker-compose ps`
- Vérifiez la configuration `bootstrap-servers` dans `application.properties`
- Assurez-vous que le port 9092 n'est pas utilisé par une autre application

#### 3. Messages non consommés
- Vérifiez les logs du Notification Service
- Confirmez que le consumer group ID correspond
- Vérifiez que les packages sont trustés dans la configuration JSON

#### 4. Erreur de désérialisation JSON
```properties
# Ajouter ceci dans notification-service/application.properties
spring.kafka.consumer.properties.spring.json.trusted.packages=com.elz.event
```

#### 5. Port déjà utilisé
```bash
# Sur Windows
netstat -ano | findstr :8080
netstat -ano | findstr :8081

# Changer les ports dans application.properties si nécessaire
```

### Logs utiles

- **Order Service logs**: Recherchez "Processing order" et "Message sent to kafka"
- **Notification Service logs**: Recherchez "Received order id" et "Notification sent"
- **Kafka logs**: `docker-compose logs kafka-broker`

## 📝 Notes supplémentaires

### Personnalisation

- **Fréquence des commandes**: Modifiez `fixedRate` dans `OrderService.java` (actuellement 2000ms)
- **Données de commande**: Modifiez les valeurs dans `OrderNotification.builder()`
- **Ports Kafka**: Modifiez le fichier `docker-compose.yml`

### Bonnes pratiques

- Utilisez des consumer groups distincts pour différents services
- Configurez la réplication des topics pour la production
- Implémentez la gestion des erreurs de consommation
- Ajoutez des métriques de monitoring (Prometheus, Grafana)
- Utilisez des schémas Avro avec Schema Registry pour la production

### Extensions possibles

- Ajouter une base de données pour persister les commandes
- Implémenter un service d'email réel pour envoyer les notifications
- Ajouter l'authentification et l'autorisation
- Implémenter la compensation pour les transactions distribuées
- Ajouter des tests d'intégration end-to-end



**Note**: Ce projet utilise Java 21 et Spring Boot 4.0.6. Assurez-vous que votre environnement est compatible avec ces versions.
