# Projet Big Data Batch Processing avec Hadoop MapReduce

Ce projet suit la meme logique que le TP : Docker, cluster Hadoop, HDFS, projet Maven Java, compilation du JAR, puis execution MapReduce avec `hadoop jar`.

## Objectif

Analyser un fichier CSV de ventes et calculer le chiffre d'affaires total par ville.

Exemple de ligne :

```text
2026-01-03;Casablanca;Ordinateur;2;6500
```

Le montant calcule par le Mapper est :

```text
quantite * prix_unitaire
```

Le Reducer additionne ensuite les montants pour chaque ville.

## Structure du projet

```text
sales-batch-mapreduce/
  docker-compose.yml
  hadoop.env
  pom.xml
  data/
    ventes.csv
  src/main/java/ma/bigdata/sales/
    SalesMapper.java
    SalesReducer.java
    SalesTotalByCity.java
```

## Prerequis Windows

Installer et demarrer :

- Docker Desktop
- Java JDK 8 ou plus
- Maven

Verifier dans PowerShell ou CMD :

```powershell
docker --version
docker compose version
java -version
mvn -version
```

## Etape 1 - Telecharger les images Hadoop

Depuis le dossier du projet :

```powershell
docker compose pull
```

Verifier les images :

```powershell
docker images
```

## Etape 2 - Demarrer le cluster Hadoop

```powershell
docker compose up -d
```

Si le cluster etait deja demarre avant une modification de `hadoop.env`, recreer les containers :

```powershell
docker compose up -d --force-recreate
```

Verifier les containers :

```powershell
docker ps
```

Les containers principaux sont :

- `hadoop-master` : NameNode HDFS
- `hadoop-worker1` : DataNode 1
- `hadoop-worker2` : DataNode 2
- `hadoop-resourcemanager` : YARN ResourceManager
- `hadoop-nodemanager1` et `hadoop-nodemanager2` : execution MapReduce

Interfaces Web :

- HDFS NameNode : http://localhost:9870
- YARN ResourceManager : http://localhost:8088
- Job History : http://localhost:8188

## Etape 3 - Entrer dans le master

```powershell
docker exec -it hadoop-master bash
```

Dans le container, verifier HDFS :

```bash
hdfs dfs -ls /
```

## Etape 4 - Preparer HDFS

Toujours dans `hadoop-master` :

```bash
hdfs dfs -mkdir -p /user/root/input
hdfs dfs -put /project/data/ventes.csv /user/root/input/
hdfs dfs -ls /user/root/input
hdfs dfs -cat /user/root/input/ventes.csv
```

Si le fichier existe deja :

```bash
hdfs dfs -rm /user/root/input/ventes.csv
hdfs dfs -put /project/data/ventes.csv /user/root/input/
```

## Etape 5 - Compiler le projet Maven

Sortir du container si necessaire :

```bash
exit
```

Compiler sous Windows, depuis le dossier du projet :

```powershell
mvn clean package
```

Le JAR est cree ici :

```text
target/sales-batch-mapreduce.jar
```

Le dossier `target` est partage automatiquement avec le container `hadoop-master` grace au volume Docker :

```yaml
./target:/project/target
```

## Etape 6 - Executer le job MapReduce

Entrer de nouveau dans le master :

```powershell
docker exec -it hadoop-master bash
```

Supprimer l'ancien dossier de sortie, car Hadoop refuse d'ecrire dans un dossier qui existe deja :

```bash
hdfs dfs -rm -r -f /user/root/output-sales
```

Lancer le job :

```bash
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-sales
```

Par defaut, le programme calcule le chiffre d'affaires par ville.

Syntaxe generale :

```bash
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity <input> <output> [ville|produit|ville-produit] [ca|quantite]
```

Les deux derniers arguments sont optionnels :

- `ville`, `produit`, `ville-produit` : type de groupement
- `ca`, `quantite` : mesure calculee

Pour grouper par produit, ajouter `produit` a la fin :

```bash
hdfs dfs -rm -r -f /user/root/output-sales-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-sales-produit produit
```

## Analyses possibles

### 1. Chiffre d'affaires par ville

```bash
hdfs dfs -rm -r -f /user/root/output-ca-ville
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-ville ville ca
hdfs dfs -cat /user/root/output-ca-ville/part-r-00000
```

### 2. Chiffre d'affaires par produit

```bash
hdfs dfs -rm -r -f /user/root/output-ca-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-produit produit ca
hdfs dfs -cat /user/root/output-ca-produit/part-r-00000
```

### 3. Quantite totale vendue par ville

```bash
hdfs dfs -rm -r -f /user/root/output-quantite-ville
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-quantite-ville ville quantite
hdfs dfs -cat /user/root/output-quantite-ville/part-r-00000
```

### 4. Quantite totale vendue par produit

```bash
hdfs dfs -rm -r -f /user/root/output-quantite-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-quantite-produit produit quantite
hdfs dfs -cat /user/root/output-quantite-produit/part-r-00000
```

### 5. Chiffre d'affaires par ville et produit

```bash
hdfs dfs -rm -r -f /user/root/output-ca-ville-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-ville-produit ville-produit ca
hdfs dfs -cat /user/root/output-ca-ville-produit/part-r-00000
```

## Etape 7 - Visualiser le resultat

Lister le dossier de sortie :

```bash
hdfs dfs -ls /user/root/output-sales
```

Afficher le fichier resultat :

```bash
hdfs dfs -cat /user/root/output-sales/part-r-00000
```

Resultat attendu :

```text
Bizerte	1310.0
Sfax	2567.0
Sousse	480.0
Tunis	6140.0
```

Resultat attendu par produit :

```text
Casque	1010.0
Clavier	475.0
Ecran	2240.0
Ordinateur	6180.0
Souris	592.0
```

## Commandes HDFS utiles

```bash
hdfs dfs -ls /
hdfs dfs -mkdir -p /chemin
hdfs dfs -put fichier.csv /chemin
hdfs dfs -cat /chemin/fichier.csv
hdfs dfs -tail /chemin/fichier.csv
hdfs dfs -get /chemin/fichier.csv .
hdfs dfs -rm -r -f /chemin
```

## Arreter ou supprimer le cluster

Arreter les containers :

```powershell
docker compose stop
```

Redemarrer :

```powershell
docker compose start
```

Supprimer les containers et le reseau :

```powershell
docker compose down
```

Supprimer aussi les donnees HDFS stockees dans les volumes Docker :

```powershell
docker compose down -v
```

## Resume rapide de l'execution

```powershell
docker compose up -d
mvn clean package
docker exec -it hadoop-master bash
```

Puis dans le container :

```bash
hdfs dfs -mkdir -p /user/root/input
hdfs dfs -put /project/data/ventes.csv /user/root/input/
hdfs dfs -rm -r -f /user/root/output-sales
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-sales
hdfs dfs -cat /user/root/output-sales/part-r-00000
```

## Mettre a jour les outputs apres modification du CSV

Quand `data/ventes.csv` change, il faut remplacer le fichier dans HDFS puis relancer les jobs.

Depuis Windows :

```powershell
cd C:\Users\micro\Desktop\bigData
mvn clean package
docker exec -it hadoop-master bash
```

Dans `hadoop-master` :

```bash
hdfs dfs -rm -r -f /user/root/input
hdfs dfs -mkdir -p /user/root/input
hdfs dfs -put /project/data/ventes.csv /user/root/input/
```

Regenerer et sauvegarder les 5 outputs :

```bash
hdfs dfs -rm -r -f /user/root/output-ca-ville
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-ville ville ca
hdfs dfs -get -f /user/root/output-ca-ville/part-r-00000 /project/data/output_v1_chiffre_affaires_par_ville.txt
```

```bash
hdfs dfs -rm -r -f /user/root/output-ca-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-produit produit ca
hdfs dfs -get -f /user/root/output-ca-produit/part-r-00000 /project/data/output_v2_chiffre_affaires_par_produit.txt
```

```bash
hdfs dfs -rm -r -f /user/root/output-quantite-ville
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-quantite-ville ville quantite
hdfs dfs -get -f /user/root/output-quantite-ville/part-r-00000 /project/data/output_v3_quantite_par_ville.txt
```

```bash
hdfs dfs -rm -r -f /user/root/output-quantite-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-quantite-produit produit quantite
hdfs dfs -get -f /user/root/output-quantite-produit/part-r-00000 /project/data/output_v4_quantite_par_produit.txt
```

```bash
hdfs dfs -rm -r -f /user/root/output-ca-ville-produit
hadoop jar /project/target/sales-batch-mapreduce.jar ma.bigdata.sales.SalesTotalByCity /user/root/input /user/root/output-ca-ville-produit ville-produit ca
hdfs dfs -get -f /user/root/output-ca-ville-produit/part-r-00000 /project/data/output_v5_chiffre_affaires_par_ville_et_produit.txt
```

## Partie 2 - Streaming avec Spark Structured Streaming

Cette deuxieme partie garde la meme logique metier que la partie batch :

- fichier de ventes au format CSV separe par `;`
- colonnes : `date`, `ville`, `produit`, `quantite`, `prix_unitaire`
- calcul du chiffre d'affaires : `quantite * prix_unitaire`
- aggregation par ville

La difference est que Spark lit un dossier en continu. Chaque nouveau fichier CSV depose dans `streaming/input` est traite comme un nouveau micro-batch.

### Architecture Spark ajoutee

Le fichier `docker-compose.yml` contient maintenant :

- `spark-master` : master Spark
- `spark-worker1` : worker Spark
- `spark-worker2` : worker Spark

Interface Web :

- Spark Master : http://localhost:8080

### Structure streaming

```text
streaming/
  input/       # dossier surveille par Spark
  samples/     # fichiers CSV d'exemple a injecter
  checkpoint/  # etat technique du stream
  output/      # resultats sauvegardes par Spark
```

Les fichiers d'exemple sont :

```text
streaming/samples/ventes_batch_1.csv
streaming/samples/ventes_batch_2.csv
```

### Demarrer Hadoop et Spark

Depuis le dossier du projet :

```powershell
docker compose up -d
docker ps
```

Verifier Spark :

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --version
```

### Compiler le projet

```powershell
mvn clean package
```

Le meme JAR contient maintenant :

- le traitement batch Hadoop MapReduce
- le traitement streaming Spark

```text
target/sales-batch-mapreduce.jar
```

### Lancer le streaming Spark

Dans un premier terminal PowerShell :

```powershell
docker exec -it spark-master /opt/spark/bin/spark-submit --class ma.bigdata.sales.streaming.SalesStreamingByCity --master spark://spark-master:7077 /project/target/sales-batch-mapreduce.jar /project/streaming/input /project/streaming/checkpoint/sales-by-city /project/streaming/output/sales-by-city
```

Le programme reste actif. A chaque micro-batch, il affiche le tableau dans le terminal et sauvegarde le dernier resultat complet dans :

```text
streaming/output/sales-by-city/
```

### Injecter des fichiers CSV

Dans un deuxieme terminal PowerShell, copier un premier fichier dans le dossier surveille :

```powershell
Copy-Item .\streaming\samples\ventes_batch_1.csv .\streaming\input\
```

Attendre quelques secondes. Spark affiche les totaux par ville.

Ajouter ensuite un deuxieme micro-batch :

```powershell
Copy-Item .\streaming\samples\ventes_batch_2.csv .\streaming\input\
```

Spark recalcule automatiquement le resultat global.

### Resultat attendu apres les deux batchs

```text
+-------+-----------------------+---------------+
|ville  |chiffre_affaires_total |quantite_totale|
+-------+-----------------------+---------------+
|Bizerte|375.0                  |5              |
|Sfax   |910.0                  |5              |
|Sousse |165.0                  |3              |
|Tunis  |3000.0                 |3              |
+-------+-----------------------+---------------+
```

### Lire le resultat sauvegarde

Le resultat Spark est sauvegarde en CSV dans `streaming/output/sales-by-city`.

Depuis PowerShell :

```powershell
Get-ChildItem .\streaming\output\sales-by-city
Get-Content .\streaming\output\sales-by-city\part-*.csv
```

Le fichier contient une ligne d'entete puis les resultats :

```text
ville;chiffre_affaires_total;quantite_totale
Bizerte;375.0;5
Sfax;910.0;5
Sousse;165.0;3
Tunis;3000.0;3
```

### Relancer le streaming depuis zero

Spark garde un checkpoint. Pour refaire le test depuis le debut, arreter le programme avec `Ctrl+C`, puis vider les dossiers techniques :

```powershell
Remove-Item .\streaming\input\*.csv -Force
Remove-Item .\streaming\checkpoint\sales-by-city -Recurse -Force
Remove-Item .\streaming\output\sales-by-city -Recurse -Force
```

Relancer ensuite `spark-submit` et recopier les fichiers d'exemple.
