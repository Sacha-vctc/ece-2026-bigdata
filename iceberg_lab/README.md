# Lab 08 : explorer des tables Iceberg avec Spark

| Fichier | Contenu |
|---|---|
| `lab08_iceberg.py` | Tout le lab (création, métadonnées, snapshots, time travel, évolution de schéma, comparaison avec Parquet) et les exercices 1 à 5 |
| `lab08_output.txt` | Sortie de l'exécution |

```bash
export ICEBERG_PACKAGE="org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
spark-submit --packages "$ICEBERG_PACKAGE" iceberg_lab/lab08_iceberg.py
```

Le nettoyage proposé à la fin du sujet (suppression de `warehouse/`) n'a volontairement pas été fait : le lab
Polaris suivant enregistre `lab.silver.orders` dans Polaris et a besoin de ces tables. Si besoin, l'option
`--rebuild` du script recrée `lab.silver.orders` et `lab.silver.users` à partir des fichiers Parquet silver.

---

## Inspecter les fichiers

**Quels fichiers contiennent les lignes ?**
Les fichiers Parquet du dossier `data/` (`00000-…-00001.parquet`). Ce sont des fichiers Parquet ordinaires, lisibles
par n'importe quel moteur.

**Quels fichiers décrivent la table ?**
Ceux du dossier `metadata/` :
- `vN.metadata.json` : schéma, partitionnement, propriétés, liste des snapshots et snapshot courant ;
- `snap-<id>-….avro` : la *manifest list* d'un snapshot, qui indique quels manifests en font partie ;
- `…-m0.avro` : les *manifests*, la liste des fichiers de données avec leurs statistiques (nombre de lignes, min et max
  par colonne) ;
- `version-hint.text` : le numéro de la version courante, propre au catalogue `hadoop`.

**Pourquoi une table Iceberg a-t-elle besoin de plus que les fichiers Parquet ?**
Un dossier de fichiers Parquet n'a ni frontière ni version : rien ne dit quels fichiers font partie de la table à un
instant donné, quel est son schéma officiel, ni ce qui a changé. Les métadonnées Iceberg apportent cette définition. La
table est exactement l'ensemble des fichiers listés par le snapshot courant. C'est ce qui permet les écritures
atomiques, l'isolation des lecteurs, le time travel, l'évolution de schéma, et l'élagage de fichiers grâce aux
statistiques, sans lister le stockage.

## Métadonnées

**Combien de snapshots, combien de fichiers de données ?**
Au départ, la table compte autant de snapshots que d'écritures déjà faites. Avec le lab Spark DataFrame, il y en a deux
dans notre cas : la création, puis l'ajout d'une commande à l'exercice 4. La table référence un fichier de données par
écriture, car le volume est petit. Les valeurs exactes figurent dans `lab08_output.txt`.

**Qu'apporte la table `snapshots`, que les fichiers Parquet ne contiennent pas ?**
L'historique de la table : l'identifiant de chaque version, son parent, la date de validation (`committed_at`),
l'opération (`append`, `overwrite`…), et un résumé (`summary`) avec le nombre de lignes et de fichiers ajoutés ou
supprimés, ainsi que les totaux. Un fichier Parquet ne connaît que son propre contenu, jamais la table ni son évolution.

## Second snapshot

**Combien de snapshots maintenant ?** Un de plus. L'opération `append` crée un nouveau snapshot, dont le parent est
le précédent.

**Les fichiers Parquet d'origine ont-ils disparu ?** Non. Le script vérifie que tous les fichiers de données initiaux
sont toujours référencés (`Original data files still referenced: True`). L'ajout écrit seulement un nouveau fichier
contenant les 3 commandes, ainsi que de nouveaux fichiers de métadonnées.

**Pourquoi un nouveau snapshot plutôt que remplacer la table ?**
Une écriture ne modifie jamais un fichier existant, car les fichiers sont immuables sur un stockage objet. Elle publie
un nouvel état complet de la table, de façon atomique. Les lecteurs en cours restent sur l'ancien snapshot et voient
une table cohérente. Les écritures concurrentes sont détectées (contrôle optimiste), et l'ancienne version reste
consultable : on peut revenir en arrière ou l'auditer.

## Time travel

**Que lit le time travel ?** Les métadonnées du snapshot demandé : sa manifest list, puis ses manifests, puis
uniquement les fichiers de données qui en faisaient partie. Ici, `VERSION AS OF <premier snapshot>` renvoie le nombre
de lignes d'avant l'ajout.

**Pourquoi sans copie complète ?** Les snapshots successifs partagent les mêmes fichiers de données. Un nouveau
snapshot référence les anciens fichiers et ajoute seulement les nouveaux. Une version ancienne n'est donc qu'une autre
liste de fichiers, qui existent déjà.

**Et si les fichiers de l'ancien snapshot étaient supprimés physiquement ?** La lecture de cette version échouerait,
avec un fichier introuvable (`FileNotFoundException` ou `NotFound`). La table courante, elle, resterait lisible tant
que ses propres fichiers existent. C'est le rôle de `expire_snapshots` : retirer proprement les anciens snapshots des
métadonnées avant de supprimer les fichiers qui ne sont plus référencés. Supprimer des fichiers à la main corrompt
l'historique.

## Évolution de schéma

**Les fichiers Parquet existants ont-ils été réécrits ?** Non (`Existing data files rewritten by ADD COLUMN: False`).
`ADD COLUMN` ne touche que les métadonnées. Les anciens fichiers n'ont pas la colonne `source`, et Iceberg la renvoie
à `NULL` pour leurs lignes. Seule la nouvelle ligne insérée contient `spark`.

**Où le nouveau schéma est-il enregistré ?** Dans un nouveau `vN.metadata.json`, qui contient la liste des schémas
(`schemas`) et l'identifiant du schéma courant (`current-schema-id`). La table `metadata_log_entries` montre la
succession de ces fichiers.

**Pourquoi au niveau de la table plutôt que dans un fichier Parquet ?**
Le schéma d'un fichier Parquet ne décrit que ce fichier. Une table contient de nombreux fichiers écrits à des moments
différents, avec des schémas différents. Iceberg identifie chaque colonne par un identifiant unique (*field id*) et
non par son nom. Il peut ainsi ajouter, renommer, supprimer ou réordonner des colonnes sans réécrire les données, et
lire correctement les anciens fichiers. Si on modifiait les fichiers un par un, il faudrait tout réécrire, et les
lecteurs verraient des schémas incohérents pendant l'opération.

## Iceberg contre Parquet

**Lequel n'est qu'une collection de fichiers Parquet ?** `silver/spark/orders.parquet/` : des `part-*.parquet` et un
marqueur `_SUCCESS`, sans aucune métadonnée de table.

**Lequel a des métadonnées et des snapshots ?** `warehouse/silver/orders/`, avec son dossier `metadata/`.

**Comment remplacer sans risque un dossier Parquet pendant qu'une requête le lit ?**
Il n'existe pas de méthode vraiment sûre avec le dossier seul. La pratique consiste à écrire la nouvelle version dans
un **autre dossier**, par exemple `orders_v2/` ou un dossier daté, puis à basculer les lecteurs : en changeant un
pointeur (vue, alias ou entrée de catalogue Hive) quand la lecture en cours est terminée, et à ne supprimer l'ancien
dossier qu'ensuite. Écrire par-dessus (`mode("overwrite")`) supprime les fichiers pendant que d'autres les lisent.

**Comment Iceberg rend-il l'état visible de façon atomique ?**
Les nouveaux fichiers de données et de métadonnées sont d'abord écrits à côté des anciens, sans être visibles. Le
commit consiste ensuite à faire pointer la table vers le nouveau `metadata.json`, en une seule opération atomique. Avec
le catalogue `hadoop`, c'est un renommage de fichier et `version-hint.text`. Avec un catalogue de service, c'est un
*compare-and-swap* du pointeur dans une base de données. Avant ce basculement, personne ne voit le nouvel état, et
après, tout le monde le voit en entier.

**Pourquoi un catalogue dès que plusieurs moteurs partagent une table ?**
Tous les moteurs (Spark, Trino, DuckDB…) doivent s'accorder sur le même pointeur de version courante. Ils doivent aussi
valider leurs commits de façon atomique, sans s'écraser mutuellement. Or le stockage objet n'offre ni verrou ni
renommage atomique. Un catalogue de service centralise ce pointeur avec un commit transactionnel. Il offre aussi un
point d'accès unique par nom de table, et la gestion des droits : qui peut lire ou écrire quoi. C'est le rôle de
Polaris dans le module suivant.

## Exercices

1. **`lab.silver.users` en Iceberg** : la table existe depuis le lab Spark DataFrame, sinon le script la crée à partir
   de `silver/spark/users.parquet`. Elle compte 50 utilisateurs.
2. **Ajout d'un lot d'utilisateurs** : 5 utilisateurs avec de nouveaux identifiants (`uuid()`) et des noms suffixés par
   `_new`. Un nouveau snapshot `append` apparaît, et le total passe à 55.
3. **Time travel** : `VERSION AS OF` sur le premier snapshot donne 50 lignes, sur le dernier 55. Le `EXCEPT` liste
   exactement les 5 nouveaux utilisateurs.
4. **Colonne `country`** : `ALTER TABLE … ADD COLUMN country`, puis l'insertion de 2 utilisateurs avec `country = 'FR'`.
   Les lignes existantes renvoient `NULL` sans aucune réécriture, seules les nouvelles lignes ont `FR`.
5. **Comparaison des dispositions S3** : les deux tables ont la même structure, `data/` pour le Parquet et `metadata/`
   pour les métadonnées. La différence tient au nombre de fichiers. Chaque écriture (création, ajout, insertion) a
   ajouté un fichier dans `data/`, et chaque commit (y compris un `ALTER TABLE`, qui n'écrit aucune donnée) a ajouté
   un `vN.metadata.json`. Chaque snapshot a en plus sa manifest list et son manifest. Les comptes figurent dans
   `lab08_output.txt`.
6. **Parquet, Iceberg, catalogue Iceberg** :
   - **Parquet** est un **format de fichier** colonnaire : il stocke efficacement des lignes dans un fichier, mais ne
     sait rien d'une table, d'un historique ou d'une transaction.
   - **Iceberg** est un **format de table** : une couche de métadonnées au-dessus de fichiers Parquet. Elle définit
     quels fichiers forment la table, son schéma et son partitionnement, et apporte les snapshots, les transactions
     ACID, le time travel et l'évolution de schéma.
   - Un **catalogue Iceberg** est le **service qui sait où se trouve chaque table** : il associe un nom
     (`silver.orders`) au `metadata.json` courant et valide les commits de façon atomique. Il peut aussi gérer les
     droits et distribuer des identifiants d'accès. Le catalogue `hadoop` de ce lab n'est qu'un fichier
     `version-hint.text` dans le bucket. Polaris est un vrai service de catalogue, partagé entre plusieurs moteurs et
     utilisateurs.
