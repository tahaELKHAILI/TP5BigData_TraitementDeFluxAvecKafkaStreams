# TP 5 : Traitement de flux avec Kafka Streams

Ce projet illustre le traitement de flux de données en temps réel en utilisant **Apache Kafka Streams** intégré à **Spring Boot**.

## Objectifs

Les principaux objectifs de ce projet sont :

- Consommer des données depuis des topics Kafka et traiter les événements en temps réel.
- Appliquer des transformations sur les flux de données (nettoyage, filtrage, validation et routage).
- Réaliser des agrégations et des analyses en temps réel sur les données en streaming.
- Gérer les messages invalides à l'aide d'un **Dead Letter Topic (DLT)**.
- Développer des applications orientées événements avec **Kafka Streams** et **Spring Boot**.

## Cas d'utilisation

Le projet met en œuvre plusieurs cas d'utilisation pratiques :

- **Traitement de texte**
  - Nettoyage des messages.
  - Validation des données.
  - Routage des messages selon leur contenu.

- **Analyse de données météorologiques**
  - Filtrage des mesures.
  - Conversion des températures.
  - Calcul de la température moyenne par station.

- **Système de comptage des clics**
  - Comptage des clics des utilisateurs en temps réel.
  - Exposition des résultats via une API REST.

## Concepts abordés

Ce projet permet de se familiariser avec les principaux concepts de **Apache Kafka Streams**, notamment :

- **KStream**
- **KGroupedStream**
- **KTable**
- Transformations de flux
- Agrégations en temps réel
- Architectures orientées événements (Event-Driven Architecture)

Ce projet constitue une introduction pratique au développement d'applications **Big Data** reposant sur le traitement de flux en temps réel avec **Kafka Streams** et **Spring Boot**.