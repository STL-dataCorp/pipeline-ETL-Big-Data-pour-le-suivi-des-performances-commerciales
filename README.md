
# 📊 Conception et déploiement d'un pipeline ETL Big Data pour le suivi des performances commerciales

![Python](https://img.shields.io/badge/Python-3.10+-blue)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5+-orange)
![PySpark](https://img.shields.io/badge/PySpark-Dataframe-red)
![MongoDB](https://img.shields.io/badge/MongoDB-NoSQL-green)
![Power BI](https://img.shields.io/badge/Power_BI-Analytique-yellow)

Système intelligent et scalable d'ingestion, de normalisation et d'analyse de données de vente multi-sources.
Ce projet permet d'automatiser un pipeline ETL (Extract, Transform, Load) Big Data pour consolider les flux hétérogènes d'un réseau d'agences et piloter les performances commerciales.

---

## 📌 Contexte du projet

À l'ère de la transformation numérique, la décentralisation des canaux de vente engendre des silos de données complexes. Les informations commerciales sont fréquemment dispersées sous des formats hétérogènes (fichiers plats, logs applicatifs, extraits de bases de données), rendant leur exploitation analytique impossible sans consolidation préalable.

Ce projet s'inscrit dans le cadre de la gestion des données massives d'un grand réseau de **50 agences télécoms** (inspiré du modèle opérationnel d'Orange Cameroun). Il simule et résout la problématique de la centralisation de flux massifs et asynchrones de transactions quotidiennes afin d'offrir une visibilité décisionnelle claire à la direction générale.

---

## 🎯 Objectif

Construire un pipeline ETL robuste et distribué comprenant :
- l'ingestion parallèle de fichiers multi-formats (CSV, JSON, Parquet) ;
- la normalisation dynamique et automatique des schémas de données (alignement sémantique) ;
- le nettoyage strict, le dédoublonnage et l'enrichissement des données par jointure de masse ;
- le calcul d'indicateurs de performance clés (KPI) financiers et humains ;
- le stockage hybride des résultats vers une couche NoSQL (MongoDB) et décisionnelle (CSV/Power BI).

---

## 📊 Dataset (Flux de données)

Le projet traite et simule des flux de données massifs répartis sur trois typologies de sources :
- **Source JSON :** Logs applicatifs issus des ventes mobiles et transactions de mobile money.
- **Source Parquet :** Flux transactionnels compressés issus des agences physiques et de l'infrastructure réseau.
- **Source CSV :** Référentiels métiers stables (Fichier des 250 commerciaux de l'entreprise).

### Variables principales après harmonisation

| Variable | Type | Description |
|---|---|---|
| transaction_id | String | Identifiant unique de la transaction (clé de dédoublonnage) |
| date_vente | Date | Date et heure de l'opération commerciale |
| produit | String | Type de service ou produit vendu (Crédit, Forfait, Orange Money) |
| montant | Long / Double | Valeur financière de la transaction |
| id_commercial | String | Clé de jointure vers le référentiel des vendeurs |
| agence | String | Nom ou code de l'agence émettrice |
| nom_vendeur | String | Nom complet du commercial (donnée enrichie) |
| region | String | Zone géographique de l'agence (donnée enrichie) |

---

## 🤖 Logique du Pipeline Big Data

- **Moteur de calcul :** Apache Spark (PySpark)
- **Architecture de traitement :** Traitement distribué en mode Batch
- **Optimisation :** Utilisation de l'optimiseur Catalyst de Spark pour minimiser les phases de Shuffling lors des jointures de masse.

### Étapes du pipeline ETL

1. **Extraction (Extract) :** Lecture parallèle des répertoires de données selon leurs formats respectifs.
2. **Harmonisation :** Script algorithmique renommant dynamiquement les variantes de colonnes (ex: `amount` ou `mnt` deviennent `montant`).
3. **Union scalable :** Fusion des flux via `unionByName` avec gestion automatique des colonnes manquantes.
4. **Nettoyage (Data Cleansing) :** Suppression des doublons sur l'identifiant unique et filtrage des valeurs aberrantes ou nulles.
5. **Enrichissement :** Jointure de type `inner join` à grande échelle entre le flux transactionnel consolidé et le référentiel des commerciaux.
6. **Agrégation (KPI) :** Calcul des métriques métiers à l'aide des fonctions d'agrégation et de fenêtrage de Spark SQL.
7. **Chargement (Load) :** Écriture simultanée dans MongoDB pour le transactionnel et en CSV pour le décisionnel.

---

## 🏗️ Architecture du projet

```text
big_data_commercial_pipeline/
│
├── data_source/                # Simulation du Data Lake (Données brutes)
│   ├── agences_json/          # Flux de transactions au format JSON
│   ├── agences_parquet/       # Flux de transactions au format Parquet
│   └── referentiels/          # Référentiel des commerciaux (CSV)
│
├── notebooks/
│   └── etl_exploration.ipynb   # Prototype et tests des fonctions Spark
│
├── output/                     # Données nettoyées et agrégées
│   ├── kpi_commerciaux/       # Export CSV des performances vendeurs
│   └── kpi_agences/           # Export CSV des performances géographiques
│
├── main.py                     # Script principal de soumission du Job Spark (ETL)
├── config.py                   # Configuration des chemins et variables de connexion
├── requirements.txt            # Dépendances Python (PySpark, PyMongo, etc.)
└── README.md                   # Documentation du projet
```
---

## 📈 Perspectives d'évolution 
Évolution du mode Batch actuel vers une architecture de traitement en temps réel à l'aide de Spark Streaming afin de capter instantanément les fluctuations du marché.  Intégration d'un orchestrateur de workflow de données (type Apache Airflow) pour planifier et monitorer l'exécution régulière du pipeline.


🚀 Lancer le projet localement
1. Cloner le repositoryBashgit clone [https://github.com/STL-dataCorp/big-data-commercial-pipeline.git](https://github.com/STL-dataCorp/big-data-commercial-pipeline.git)
cd big-data-commercial-pipeline
2. Créer et activer l'environnement virtuelBashpython -m venv venv
Windows :Bashvenv\Scripts\activate
Linux / Mac :Bashsource venv/bin/activate
3. Installer les dépendancesBashpip install -r requirements.txt
4. Lancer l'instance locale MongoDBAssurez-vous que votre serveur MongoDB local est démarré sur le port par défaut (27017).5. Exécuter le pipeline ETL (Job Spark)Bashpython main.py
Le script va initialiser la session Spark, charger les fichiers du dossier data_source/, exécuter les transformations, afficher les KPI dans la console, puis écrire les résultats dans MongoDB et dans le dossier output/.

🔌 Aperçu du Code : Harmonisation DynamiqueAlgorithme de mapping de schémaPythondef harmoniser_schema(df):
    # Dictionnaire de correspondance sémantique
    mapping = {
        "id_trans": "transaction_id",
        "sale_date": "date_vente", 
        "date_v": "date_vente",
        "amount": "montant", 
        "mnt": "montant",
        "vendeur_id": "id_commercial", 
        "id_vendeur": "id_commercial"
    }
    
    # Renommer dynamiquement si la colonne source existe
    for col_source, col_destination in mapping.items():
        if col_source in df.columns:
            df = df.withColumnRenamed(col_source, col_destination)
            
    return df

## 🧪 Indicateurs Métiers Générés (KPI)
Métrique Fonction Spark SQL 
Objectif Métier Chiffre d'Affaires Global sum("montant") 
Évaluation de la santé financière globale Top 5 Commerciaux groupBy().sum().sort(desc)Identification des meilleurs agents de terrain Performance AgencegroupBy("agence").agg()Classement des agences les plus rentables Atteinte des Objectifswhen(col("CA") >= col("quota"), "OK").otherwise("OK")
Suivi et pilotage des primes de rendement

## 🛠️ Technologies utilisées
Technologie Rôle
Python 3.10+ Langage de programmation principal
Apache Spark / PySpark Moteur de calcul distribué (Dataframe API)
MongoDB  Base de données NoSQL (Stockage opérationnel)
Mongo-Spark-Connector  Connecteur natif d'écriture distribuée 
Spark-Mongo Power BI Couche de restitution et de Data Visualization

---

## 👤 Auteur

**GEUTUI TCHEUTOU SAINT LOIC**
Étudiant en Data Science / Intelligence Artificielle