# Lab 09 : gouverner des tables Iceberg avec Polaris

| Fichier | Contenu |
|---|---|
| `../polaris/deployment/` | Chart Helm de Polaris (lab 1 : PostgreSQL, Polaris, Job de bootstrap des rôles) |
| `lab09_polaris.py` | Lab 2 en plusieurs étapes, une session Spark par principal |
| `silver_reader_setup.sh` | Exercice 2 : rôle de catalogue `silver_reader` limité au namespace `silver` |
| `lab09_output.txt` | Sortie des étapes |

```bash
export ICEBERG_PACKAGE="org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
OPTS="--packages $ICEBERG_PACKAGE --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"
spark-submit $OPTS polaris_lab/lab09_polaris.py dev
spark-submit $OPTS polaris_lab/lab09_polaris.py analyst
spark-submit $OPTS polaris_lab/lab09_polaris.py dev-check
bash polaris_lab/silver_reader_setup.sh && set -a && . ~/.polaris-credentials.env && set +a
spark-submit $OPTS polaris_lab/lab09_polaris.py silver-reader
spark-submit $OPTS polaris_lab/lab09_polaris.py cleanup
```

Les identifiants des principals (`~/.polaris-credentials.env`) restent **hors du dépôt Git**.

---

## Session Spark avec le catalogue Polaris

**Quel composant a répondu à chacun des deux `SHOW NAMESPACES` ?**
- `SHOW NAMESPACES IN lab` : c'est **Spark lui-même**, à travers le `HadoopCatalog` d'Iceberg, qui a listé les dossiers
  sous `s3a://<bucket>/warehouse/`. Aucun serveur n'intervient. On le voit au type `hadoop` du catalogue, et au fait
  que la commande marche sans identifiant Polaris.
- `SHOW NAMESPACES IN polaris` : c'est **le serveur Polaris**, interrogé par le client REST d'Iceberg
  (`GET /api/catalog/v1/<catalogue>/namespaces`). On le voit au type `rest` et à l'URI
  `http://polaris:8181/api/catalog`. Si Polaris est arrêté, la commande échoue, et la réponse contient les namespaces
  enregistrés dans Polaris, pas forcément les dossiers du bucket.

**Où l'identifiant est-il utilisé ?**
L'identifiant `clientId:clientSecret` du principal est utilisé **dans les requêtes à Polaris**. Le client REST
l'échange contre un jeton OAuth (`/oauth/tokens`), puis envoie ce jeton dans chaque appel au catalogue. Il n'est pas
stocké dans le bucket. Les **fichiers**, eux, sont lus et écrits avec les clés S3 de la session Spark
(`fs.s3a.*`), car ce stockage ne fait pas de *credential vending* : Polaris ne distribue pas d'identifiants S3 temporaires.

## Enregistrer la table silver

**Qu'a écrit `register_table`, dans Polaris et dans le bucket ?**
Dans **Polaris**, une entrée de table `silver.orders` qui pointe vers le `metadata.json` donné, stockée dans la base
PostgreSQL du catalogue. Dans le **bucket, rien** : le script compte les objets sous `warehouse/silver/orders/` avant
et après, et le nombre est identique. Aucune donnée n'est copiée, et Polaris ne fait que référencer les métadonnées
existantes.

**Pourquoi est-il dangereux de continuer à écrire via `lab` ?**
Il y a désormais **deux pointeurs indépendants** vers la même table : `version-hint.text` pour le catalogue `hadoop`,
et l'entrée en base pour Polaris. Un commit fait via `lab` crée un `v(N+1).metadata.json` et déplace seulement le
pointeur Hadoop. Polaris reste sur l'ancienne version et ne voit pas ces données. Si on écrit ensuite via Polaris, on
part de l'ancienne version : les deux historiques divergent, des commits sont perdus, et les fichiers de l'un peuvent
être supprimés comme orphelins par la maintenance de l'autre. Une table ne doit avoir **qu'un seul catalogue maître**.

## Créer des tables en tant que `dev`

**Où Polaris a-t-il stocké les fichiers de `silver.users`, et pourquoi ?**
Sous `s3://<bucket>/warehouse/silver/users/`, avec les sous-dossiers `data/` et `metadata/`. C'est l'emplacement par
défaut, obtenu à partir de la propriété `default-base-location` du catalogue (`s3://<bucket>/warehouse/`), suivie du
namespace puis du nom de la table. Il fait partie des `allowedLocations` du catalogue. Dans notre cas, c'est le même dossier que la table Hadoop `lab.silver.users` du lab Iceberg :
les deux tables y coexistent (`v1..vN.metadata.json` pour Hadoop, `00000-<uuid>.metadata.json` pour Polaris) sans se
mélanger, car chacune ne lit que les fichiers listés par ses propres métadonnées. En pratique, on donnerait à chaque
catalogue son propre emplacement pour éviter toute confusion. Les fichiers de métadonnées
créés par Polaris sont nommés `00000-<uuid>.metadata.json`, et non `vN.metadata.json` comme avec le catalogue Hadoop.

**Différence entre « enregistrée » et « créée via Polaris » pour les fichiers de données ?**
- Une table **enregistrée** (`silver.orders`) garde des fichiers écrits **par un autre catalogue**. Polaris n'a fait
  qu'adopter un `metadata.json` existant, sans rien écrire. Son historique commence avant Polaris.
- Une table **créée via Polaris** (`silver.users`) a des fichiers écrits **sous le contrôle de Polaris** : Polaris
  choisit leur emplacement, vérifie qu'il est autorisé, et enregistre chaque commit dans sa base dès le premier
  snapshot. Dans les deux cas, les fichiers sont dans le même bucket et au même format. Seul change le catalogue qui
  en est propriétaire depuis l'origine.

## Changement de schéma en tant que `dev`

**Quel fichier de métadonnées enregistre le changement ?**
Un **nouveau** `metadata.json` de `silver.users`, de la forme `00001-<uuid>.metadata.json`, visible dans
`metadata_log_entries`. Ce n'est **pas** le fichier pointé par `register_table` : celui-là concernait `silver.orders`,
qui n'a pas été modifiée, et un commit ne modifie jamais un `metadata.json` existant, il en crée un nouveau.

**Quel privilège Polaris vérifie-t-il ?**
`TABLE_WRITE_PROPERTIES`, c'est-à-dire la modification des métadonnées et du schéma d'une table. Il est inclus dans
`CATALOG_MANAGE_CONTENT`, que `dev` possède via `catalog_contributor`.

## Lecture en tant qu'`analyst`

`SHOW TABLES` et le `SELECT … GROUP BY product` fonctionnent. L'`INSERT` et l'`ALTER TABLE` échouent avec une
erreur `ForbiddenException`, qui indique que le principal n'est pas autorisé à faire l'opération sur la table. Le
message exact figure dans `lab09_output.txt`.

**Quel privilège manque pour l'`INSERT` ? Que fournit `catalog_reader` ?**
Il manque **`TABLE_WRITE_DATA`**, qui permet d'ajouter un snapshot à une table, et pour l'`ALTER`,
`TABLE_WRITE_PROPERTIES`. `catalog_reader` ne fournit que `TABLE_READ_DATA` (lire les données),
`TABLE_READ_PROPERTIES` (lire les métadonnées) et `CATALOG_READ_PROPERTIES` (lire la configuration du catalogue).

**L'`INSERT` refusé a-t-il créé un snapshot ?**
Non. L'étape `dev-check` montre la même liste de snapshots qu'avant. Spark peut avoir écrit un fichier de données dans
le bucket avant de demander le commit, car l'analyst lit et écrit les fichiers avec les clés S3 de la session. Mais
Polaris a refusé le commit : la table ne référence pas ce fichier, qui reste orphelin. C'est la limite de ce stockage
**sans credential vending**. Polaris contrôle les **métadonnées** (les commits), mais pas l'accès physique aux
**fichiers**, qui dépend uniquement des clés S3. Avec le credential vending, Polaris remettrait à chaque principal des
identifiants S3 limités aux tables qu'il a le droit de lire ou d'écrire.

## Exercices

**1. Supprimer la colonne `country`.**
`ALTER TABLE polaris.silver.users DROP COLUMN country` crée un nouveau `metadata.json` avec un nouvel identifiant de
schéma (`latest_schema_id` dans `metadata_log_entries`), mais **aucun nouveau snapshot**. La liste des snapshots est
identique avant et après. C'est une opération de **métadonnées** : Iceberg retire la colonne du schéma courant, et les
fichiers Parquet ne sont pas réécrits. La colonne n'est simplement plus projetée à la lecture. Son identifiant de champ
n'est jamais réutilisé, si bien qu'une colonne `country` ajoutée plus tard ne relirait pas les anciennes valeurs.

**2. Rôle `silver_reader`, limité au namespace `silver`.**
Le script `silver_reader_setup.sh` crée la chaîne suivante :
`principal silver_reader → principal role silver_data_reader → catalog role silver_reader`.
Le rôle reçoit les privilèges `TABLE_LIST`, `TABLE_READ_PROPERTIES`, `TABLE_READ_DATA` et `NAMESPACE_READ_PROPERTIES`,
accordés **sur le namespace `silver` uniquement** (`"type": "namespace", "namespace": ["silver"]`), et non sur tout le
catalogue comme `catalog_reader`. `dev` crée ensuite le namespace `gold` et la table `gold.orders_by_product`.
L'étape `silver-reader` montre que ce principal peut lister et lire `silver`, mais qu'il est refusé (`Forbidden`) sur
`gold` et pour toute écriture. Les privilèges accordés sur un namespace s'appliquent aux tables qu'il contient. Polaris
évalue les droits selon la hiérarchie catalogue → namespace → table, ce qui permet un découpage plus fin que le niveau
catalogue.

## Nettoyage

`polaris.silver.users` et `polaris.gold` (avec sa table) sont supprimés en tant que `dev`. **`silver.orders` reste
enregistrée** dans Polaris, car le lab Trino la lit.
