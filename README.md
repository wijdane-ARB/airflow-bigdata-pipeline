# Big Data Pipeline — Apache Airflow

![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.1-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-13-4169E1?logo=postgresql&logoColor=white)

> Pipeline pédagogique de traitement de données, orchestré avec Apache Airflow dans un environnement conteneurisé.

**Master Systèmes Distribués et Intelligence Artificielle — ENSET Mohammedia**  
**Auteur : Wijdane AARROUB**

## Sommaire

- [Objectifs](#objectifs)
- [Architecture](#architecture)
- [Pipeline de données](#pipeline-de-données)
- [Installation](#installation)
- [Exécution et résultats](#exécution-et-résultats)
- [Gestion des erreurs](#gestion-des-erreurs)
- [Structure du projet](#structure-du-projet)
- [Sécurité et limites](#sécurité-et-limites)

## Objectifs

- Automatiser un workflow de données à l'aide d'un DAG Airflow.
- Organiser les données en trois zones : Raw, Processed et Curated.
- Gérer les dépendances, la planification et les états des tâches.
- Observer les journaux d'exécution et expérimenter la reprise après erreur.
- Déployer une infrastructure reproductible avec Docker Compose.

## Architecture

```mermaid
flowchart TD
    U[Utilisateur] --> W[Airflow Webserver : 8080]
    W --> P[(PostgreSQL : métadonnées)]
    S[Airflow Scheduler / LocalExecutor] --> P
    S --> I[Ingestion]
    I --> R[(Raw)]
    R --> V[Validation]
    V --> T[Transformation]
    T --> PR[(Processed)]
    PR --> L[Chargement]
    L --> C[(Curated)]
    C --> A[Analytics]
    S --> G[(Journaux partagés)]
    W --> G
```

| Composant | Responsabilité |
|---|---|
| Airflow Webserver | Interface de supervision et déclenchement manuel |
| Airflow Scheduler | Planification et orchestration des tâches |
| LocalExecutor | Exécution locale des tâches dans l'environnement du scheduler |
| PostgreSQL 13 | Persistance des métadonnées Airflow |
| Docker Compose | Configuration et démarrage des services |
| Volumes et bind mounts | Persistance des métadonnées et partage des DAG, données et journaux |

## Pipeline de données

**DAG :** `bigdata_pipeline_complete`

```mermaid
flowchart LR
    I[ingest] --> V[validate] --> T[transform] --> L[load_lakehouse] --> A[analytics]
```

| Tâche | Traitement réalisé | Sortie |
|---|---|---|
| `ingest` | Génération d'un CSV de démonstration | `raw/sales.csv` |
| `validate` | Vérification de l'existence du fichier source | Succès ou exception |
| `transform` | Copie du contenu source | `processed/sales_clean.csv` |
| `load_lakehouse` | Copie vers la zone Curated | `curated/sales_curated.csv` |
| `analytics` | Émission d'un message de disponibilité | Journal Airflow |

Paramètres : `@daily`, `catchup=False`, `PythonOperator`, règle de déclenchement par défaut `all_success`. Une tâche en échec empêche l'exécution normale des tâches dépendantes.

## Installation

### Prérequis

- Git
- Docker Desktop ou Docker Engine avec Docker Compose v2
- Accès au dépôt GitHub (privé lors de sa création)
- Port local 8080 disponible

### 1. Cloner le dépôt

```powershell
git clone https://github.com/wijdane-ARB/airflow-bigdata-pipeline.git
cd airflow-bigdata-pipeline
```

### 2. Configurer la clé secrète

Sous PowerShell, pour une nouvelle installation uniquement :

```powershell
Copy-Item .env.example .env
$bytes = New-Object byte[] 32
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($bytes)
$rng.Dispose()
$key = [Convert]::ToBase64String($bytes)
"AIRFLOW_SECRET_KEY=$key" | Set-Content -Encoding ASCII .env
```

Ne pas remplacer la clé d'une installation existante sans nécessité. Le fichier `.env` est exclu de Git.

### 3. Initialiser Airflow

```powershell
docker compose pull
docker compose up -d postgres
docker compose run --rm airflow-webserver airflow db migrate
docker compose run --rm airflow-webserver airflow users create --username airflow --firstname Admin --lastname Airflow --role Admin --email admin@example.com
```

Choisir un mot de passe administrateur lors de la création du compte. Ne créer le compte qu'une seule fois.

### 4. Démarrer les services

```powershell
docker compose up -d
docker compose ps
```

Ouvrir [http://127.0.0.1:8080](http://127.0.0.1:8080), se connecter, activer le DAG et déclencher une exécution manuelle.

## Exécution et résultats

Les exécutions planifiées et manuelles ont été observées avec les cinq tâches en succès. Les trois fichiers CSV ont été contrôlés.

```csv
client,amount
A,100
B,200
A,150
C,300
```

| Indicateur calculé à partir du CSV | Valeur |
|---|---:|
| Transactions | 4 |
| Clients distincts | 3 |
| Montant total | 750 |
| Total client A | 250 |
| Total client B | 200 |
| Total client C | 300 |

Ces agrégats décrivent les données de démonstration ; ils ne sont pas calculés par la tâche `analytics` actuelle.

### Vérification locale

```powershell
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
Get-Content data\raw\sales.csv
Get-Content data\processed\sales_clean.csv
Get-Content data\curated\sales_curated.csv
Get-FileHash data\raw\sales.csv, data\processed\sales_clean.csv, data\curated\sales_curated.csv
```

Le journal de la tâche Analytics contient le message `Données prêtes pour BI / Machine Learning`.

## Gestion des erreurs

### Simulation d'une donnée manquante

Sur une installation de démonstration sans exécution concurrente :

1. Terminer une exécution du DAG.
2. Renommer temporairement `data/raw/sales.csv` en `sales_backup.csv`.
3. Dans Airflow, effacer l'état de `validate` et de ses tâches en aval avec **Clear** et **Downstream**, sans relancer `ingest`.
4. Observer l'exception `ValueError: Données manquantes` et le blocage des tâches dépendantes.
5. Restaurer le fichier source, puis effacer à nouveau les états de `validate` et des tâches en aval.
6. Vérifier les états et les journaux dans la même exécution du DAG.

L'expérimentation a montré un échec de validation, des tâches en aval bloquées, puis un retour à cinq tâches en succès. La comparaison des identifiants d'exécution avant/après reste à documenter pour établir formellement la reprise sélective.

### Diagnostic des journaux HTTP 403

Une erreur d'accès aux journaux a été corrigée en configurant une clé `AIRFLOW__WEBSERVER__SECRET_KEY` commune au webserver et au scheduler, ainsi qu'un répertoire de journaux partagé. La consultation des journaux a ensuite fonctionné.

## Structure du projet

```text
airflow-bigdata-pipeline/
├── .env.example
├── .gitignore
├── docker-compose.yml
├── README.md
├── dags/
│   └── bigdata_pipeline.py
└── data/
    ├── raw/.gitkeep
    ├── processed/.gitkeep
    └── curated/.gitkeep
```

Le dossier `logs/`, les CSV générés et le fichier `.env` sont exclus du dépôt.

## Arrêt des services

```powershell
docker compose stop
```

Cette commande conserve les conteneurs et les données. Éviter `docker compose down -v` sauf si la suppression des métadonnées PostgreSQL est intentionnelle.

## Sécurité et limites

- Interface web limitée à `127.0.0.1` ; clé secrète externe au dépôt.
- Identifiants PostgreSQL de démonstration présents dans Compose : à remplacer pour tout déploiement réel.
- Versions historiques d'Airflow et PostgreSQL : environnement pédagogique, non recommandé pour la production sans mise à niveau.
- Validation limitée à la présence du fichier ; aucun contrôle de schéma ou de qualité.
- Transformation et Lakehouse simulés par des copies CSV ; aucun moteur distribué ni format transactionnel Lakehouse.
- Analytics signale la disponibilité des données, sans exécuter de modèle ML ni de tableau de bord BI.
- Fichiers à noms fixes : le pipeline n'est pas conçu pour des exécutions concurrentes.

### Perspectives

Validation de schéma et de qualité, transformations réelles, partitionnement des données, intégration Spark/Delta Lake, tests automatisés et gestion renforcée des secrets.

## Auteur

**Wijdane AARROUB** — Master SDIA, ENSET Mohammedia  
[Profil GitHub](https://github.com/wijdane-ARB)

Projet académique consacré à l'orchestration et à la supervision des workflows de données.
