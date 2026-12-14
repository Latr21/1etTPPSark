import sys
from pyspark import SparkContext

jour = sys.argv[1]
sc = SparkContext(appName="pages_fr_" + jour)
sc.setLogLevel("WARN")

lignes = sc.textFile("/work/data/pageviews/" + jour + "/*.gz")


def decouper(ligne):
    morceaux = ligne.split(" ")
    if len(morceaux) != 4:
        return []
    return [(morceaux[0], morceaux[1], int(morceaux[2]))]


def garder(t):
    projet, page, vues = t
    return projet in ("fr", "fr.m") and page != "-" and ":" not in page


vues_par_page = (lignes.flatMap(decouper)
                 .filter(garder)
                 .map(lambda t: (t[1], t[2]))
                 .reduceByKey(lambda a, b: a + b)
                 .cache())

q1 = vues_par_page.count()
q2 = vues_par_page.map(lambda pv: pv[1]).sum()
q3 = vues_par_page.takeOrdered(10, key=lambda pv: -pv[1])
q4 = (vues_par_page
      .map(lambda pv: (len(pv[0].split("_")), pv[1]))
      .reduceByKey(lambda a, b: a + b)
      .sortByKey()
      .collect())

print("Q1 :", q1)
print("Q2 :", q2)
print("Q3 :")
for page, vues in q3:
    print("  ", page, vues)
print("Q4 :")
for nb_mots, vues in q4:
    print("  ", nb_mots, "mot(s) :", vues)

sc.stop()
