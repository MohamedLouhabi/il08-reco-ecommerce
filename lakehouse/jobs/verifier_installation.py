# -*- coding: utf-8 -*-
"""Vérifie que l'image Spark fonctionne avec MinIO (S3A) et Apache Hudi.
 
Écrit une mini table Hudi de 3 lignes dans s3a://bronze/_verification, fait un upsert,
relit le résultat puis affiche OK.
Lancement : docker run --rm --network il08-reco-ecommerce_default il08-lakehouse
"""
from pyspark.sql import functions as F
 
import commun
 
CHEMIN = "s3a://%s/_verification" % commun.BUCKET_BRONZE
 
 
def main():
    spark = commun.session("il08-verification")
    print("Spark", spark.version, "| MinIO :", commun.env("S3_ENDPOINT", "http://minio:9000"))
 
    # 1) insertion de 3 lignes
    df = spark.createDataFrame([("a", 1), ("b", 2), ("c", 3)], "id STRING, valeur INT") \
              .withColumn("maj_le", F.current_timestamp())
    df.write.format("hudi").options(**commun.options_hudi("verification", "id", "maj_le")) \
      .mode("overwrite").save(CHEMIN)
 
    # 2) upsert : la ligne « a » change, la ligne « d » est nouvelle
    maj = spark.createDataFrame([("a", 100), ("d", 4)], "id STRING, valeur INT") \
               .withColumn("maj_le", F.current_timestamp())
    commun.ecrire_hudi(maj, CHEMIN, "verification", cle="id", precombine="maj_le")
 
    resultat = commun.lire_hudi(spark, CHEMIN).select("_hoodie_commit_time", "id", "valeur").orderBy("id")
    resultat.show(truncate=False)
    attendu = {"a": 100, "b": 2, "c": 3, "d": 4}
    obtenu = {r.id: r.valeur for r in resultat.collect()}
    print("OK : MinIO + Hudi fonctionnent" if obtenu == attendu else "ERREUR : %s" % obtenu)
    spark.stop()
 
 
if __name__ == "__main__":
    main()
 