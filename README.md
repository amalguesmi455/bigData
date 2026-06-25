# Projet Big Data - Ventes

Projet simple en deux parties :

1. **Batch processing avec Hadoop MapReduce**
2. **Streaming avec Spark Structured Streaming**

Le fichier de base est :

```text
data/ventes.csv
```

Format des ventes :

```text
date;ville;produit;quantite;prix_unitaire
```

Le chiffre d'affaires est calcule avec :

```text
quantite * prix_unitaire
```

## Structure

```text
bigData/
  docker-compose.yml
  hadoop.env
  pom.xml
  data/
    ventes.csv
    output_*.txt
  streaming/
    input/
    samples/
    checkpoint/
    output/
  src/main/java/ma/bigdata/sales/
    SalesMapper.java
    SalesReducer.java
    SalesTotalByCity.java
    streaming/
      SalesStreamingByCity.java
```

## Prerequis

Installer et demarrer :

- Docker Desktop
- Java JDK
- Maven

Verifier :

```powershell
docker --version
docker compose version
java -version
mvn -version
```

## Demarrer le projet

Depuis le dossier du projet :

```powershell
cd C:\Users\micro\Desktop\bigData
docker compose up -d
mvn clean package
```

Verifier les conteneurs :

```powershell
docker ps
```

Interfaces utiles :

- Hadoop HDFS : http://localhost:9870
- Hadoop YARN : http://localhost:8088
- Spark Master : http://localhost:8080

## Partie 1 - Commandes Hadoop MapReduce

Entrer dans le conteneur Hadoop master :

```powershell
docker exec -it hadoop-master bash
```

Preparer le dossier HDFS :

```bash
hdfs dfs -rm -r -f /user/root/input
hdfs dfs -mkdir -p /user/root/input
hdfs dfs -put /project/data/ventes.csv /user/root/input/
hdfs dfs -ls /user/root/input
```

Syntaxe generale du job :

```bash
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity <input> <output> [ville|produit|ville-produit] [ca|quantite]
```

### 1. Chiffre d'affaires par ville

```bash
hdfs dfs -rm -r -f /user/root/output-ca-ville
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-ville ville ca
hdfs dfs -cat /user/root/output-ca-ville/part-r-00000
```

Sauvegarder le resultat dans `data/` :

```bash
hdfs dfs -get -f /user/root/output-ca-ville/part-r-00000 /project/data/output_v1_chiffre_affaires_par_ville.txt
```

### 2. Chiffre d'affaires par produit

```bash
hdfs dfs -rm -r -f /user/root/output-ca-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-produit produit ca
hdfs dfs -cat /user/root/output-ca-produit/part-r-00000
```

Sauvegarder le resultat :

```bash
hdfs dfs -get -f /user/root/output-ca-produit/part-r-00000 /project/data/output_v2_chiffre_affaires_par_produit.txt
```

### 3. Quantite totale par ville

```bash
hdfs dfs -rm -r -f /user/root/output-quantite-ville
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-quantite-ville ville quantite
hdfs dfs -cat /user/root/output-quantite-ville/part-r-00000
```

Sauvegarder le resultat :

```bash
hdfs dfs -get -f /user/root/output-quantite-ville/part-r-00000 /project/data/output_v3_quantite_par_ville.txt
```

### 4. Quantite totale par produit

```bash
hdfs dfs -rm -r -f /user/root/output-quantite-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-quantite-produit produit quantite
hdfs dfs -cat /user/root/output-quantite-produit/part-r-00000
```

Sauvegarder le resultat :

```bash
hdfs dfs -get -f /user/root/output-quantite-produit/part-r-00000 /project/data/output_v4_quantite_par_produit.txt
```

### 5. Chiffre d'affaires par ville et produit

```bash
hdfs dfs -rm -r -f /user/root/output-ca-ville-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-ville-produit ville-produit ca
hdfs dfs -cat /user/root/output-ca-ville-produit/part-r-00000
```

Sauvegarder le resultat :

```bash
hdfs dfs -get -f /user/root/output-ca-ville-produit/part-r-00000 /project/data/output_v5_chiffre_affaires_par_ville_et_produit.txt
```

Sortir du conteneur :

```bash
exit
```

## Partie 2 - Commandes Spark Streaming

Le streaming lit les nouveaux fichiers CSV ajoutes dans :

```text
streaming/input/
```

Les fichiers d'exemple sont dans :

```text
streaming/samples/
```

Le resultat est sauvegarde dans :

```text
streaming/output/sales-by-city/
```

### Nettoyer un ancien test

Depuis PowerShell :

```powershell
Remove-Item .\streaming\input\*.csv -Force -ErrorAction SilentlyContinue
Remove-Item .\streaming\checkpoint\sales-by-city -Recurse -Force -ErrorAction SilentlyContinue
Remove-Item .\streaming\output\sales-by-city -Recurse -Force -ErrorAction SilentlyContinue
```

### Lancer Spark Streaming

Dans un premier terminal PowerShell :

```powershell
docker exec -it spark-master /opt/spark/bin/spark-submit --class ma.bigdata.sales.streaming.SalesStreamingByCity --master spark://spark-master:7077 /project/target/sales-batch-mapreduce.jar /project/streaming/input /project/streaming/checkpoint/sales-by-city /project/streaming/output/sales-by-city
```

Le programme reste actif. Il attend les fichiers CSV.

### Injecter les fichiers CSV

Dans un deuxieme terminal PowerShell :

```powershell
cd C:\Users\micro\Desktop\bigData
Copy-Item .\streaming\samples\ventes_batch_1.csv .\streaming\input\
Copy-Item .\streaming\samples\ventes_batch_2.csv .\streaming\input\
```

Spark affiche le resultat dans le premier terminal et l'enregistre dans `streaming/output/sales-by-city/`.

### Lire le resultat Spark sauvegarde

Dans PowerShell :

```powershell
Get-ChildItem .\streaming\output\sales-by-city
Get-Content .\streaming\output\sales-by-city\part-*.csv
```

Exemple de resultat :

```text
ville;chiffre_affaires_total;quantite_totale
Bizerte;375.0;5
Sfax;910.0;5
Sousse;165.0;3
Tunis;3000.0;3
```

Arreter le streaming :

```text
Ctrl + C
```

## Arreter le projet

Arreter les conteneurs :

```powershell
docker compose stop
```

Redemarrer :

```powershell
docker compose start
```

Supprimer les conteneurs :

```powershell
docker compose down
```

Supprimer aussi les volumes Hadoop :

```powershell
docker compose down -v
```
