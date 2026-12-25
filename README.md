# Big Data Pipeline with Apache Airflow

## Description

Pipeline Big Data pedagogique orchestre avec Apache Airflow
dans un environnement Docker et PostgreSQL.

## Architecture

RAW -> Validation -> Transformation -> CURATED -> Analytics

## Technologies

- Apache Airflow 2.8.1
- PostgreSQL 13
- Docker et Docker Compose
- Python
- LocalExecutor

## Pipeline

| Tache | Description |
|---|---|
| ingest | Generation du fichier source CSV |
| validate | Verification de la presence du fichier |
| transform | Simulation de la transformation |
| load_lakehouse | Chargement dans la zone Curated |
| analytics | Preparation pour BI et Machine Learning |

## Installation

1. Cloner le depot.
2. Copier .env.example vers .env.
3. Remplacer la valeur AIRFLOW_SECRET_KEY par une cle aleatoire.
4. Executer les commandes suivantes :

```bash
docker compose pull
docker compose up -d postgres
docker compose run --rm airflow-webserver airflow db migrate
docker compose run --rm airflow-webserver airflow users create --username airflow --firstname Admin --lastname Airflow --role Admin --email admin@example.com
docker compose up -d
```

Choisir un mot de passe lors de la creation du compte.

Interface Airflow : http://127.0.0.1:8080

## Orchestration

- DAG : bigdata_pipeline_complete
- Planification : @daily
- Catchup : False
- Trigger rule : all_success

## Tests realises

- Execution automatique et manuelle
- Verification des fichiers CSV
- Consultation des logs
- Simulation d'une erreur de validation
- Blocage des taches dependantes
- Reprise selective avec Clear

## Ameliorations techniques

- Persistance PostgreSQL
- Healthcheck PostgreSQL
- Cle secrete partagee
- Persistance des logs
- Acces web limite a localhost
- Exclusion des secrets avec Git

## Limites

La transformation et le Lakehouse sont simules avec
des fichiers CSV. Aucun moteur de traitement distribue
ni modele Machine Learning n'est execute.

Les identifiants PostgreSQL sont reserves a un environnement
pedagogique local. Les versions utilisees ne constituent
pas une configuration de production.

## Auteur

Wijdane AARROUB
Master SDIA - ENSET Mohammedia
