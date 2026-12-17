#!/usr/bin/env python3
"""
Traitement des données collectées (version Python, sans compilation).

Lit le fichier JSONL produit par le collecteur et calcule les mêmes statistiques
que le processeur C++ (pages, paragraphes, mots, mots uniques, top N), en gérant
correctement les accents. Écrit un rapport JSON et un CSV du top des mots.

Usage :
    python processeur/traitement.py resultats/xxx/donnees.jsonl -n 20
"""

import argparse
import csv
import json
import re
import sys
import time
from collections import Counter
from pathlib import Path

# Un mot = au moins 3 lettres (chiffres et "_" exclus), accents compris
MOTIF_MOT = re.compile(r"[^\W\d_]{3,}")

# Mots vides français et anglais les plus courants (retirés du top par défaut)
MOTS_VIDES = set("""
les des une est pas pour que qui dans par sur avec son ses aux mais plus
tout tous elle ils nous vous leur leurs cette ces sont ont été être avoir fait
comme ainsi entre aussi alors donc car sans sous chez dont tres très même
the and for that with this from are was were have has had not but you your
they their them its our will can all any into than then there these those
also been more most such which what when where who how about over only
""".split())


def traiter(chemin_jsonl: Path, nb_top: int, garder_mots_vides: bool) -> dict:
    """Parcourt le JSONL ligne par ligne (mémoire constante) et retourne les stats."""
    debut = time.perf_counter()
    pages = paragraphes = mots_total = lignes_malformees = 0
    frequences: Counter = Counter()
    domaines: Counter = Counter()

    with open(chemin_jsonl, "r", encoding="utf-8", errors="replace") as f:
        for ligne in f:
            ligne = ligne.strip()
            if not ligne:
                continue
            try:
                page = json.loads(ligne)
            except json.JSONDecodeError:
                lignes_malformees += 1
                continue
            if not isinstance(page, dict):
                lignes_malformees += 1
                continue

            pages += 1
            url = page.get("url") or ""
            domaines[url.split("/")[2] if url.count("/") >= 2 else "?"] += 1

            textes = [page.get("titre") or ""]
            liste_paragraphes = page.get("paragraphes") or []
            if isinstance(liste_paragraphes, list):
                textes += [p for p in liste_paragraphes if isinstance(p, str)]
                paragraphes += sum(isinstance(p, str) for p in liste_paragraphes)

            for texte in textes:
                mots = MOTIF_MOT.findall(texte.lower())
                mots_total += len(mots)
                frequences.update(mots)

    if not garder_mots_vides:
        frequences_top = Counter({m: c for m, c in frequences.items() if m not in MOTS_VIDES})
    else:
        frequences_top = frequences

    duree = time.perf_counter() - debut
    taille_mo = chemin_jsonl.stat().st_size / (1024 * 1024)
    return {
        "fichier": str(chemin_jsonl),
        "pages": pages,
        "paragraphes": paragraphes,
        "mots": mots_total,
        "mots_uniques": len(frequences),
        "lignes_malformees": lignes_malformees,
        "pages_par_domaine": dict(domaines.most_common()),
        "top_mots": frequences_top.most_common(nb_top),
        "mots_vides_retires": not garder_mots_vides,
        "duree_secondes": round(duree, 3),
        "debit_mo_par_s": round(taille_mo / duree, 2) if duree > 0 else None,
    }


def ecrire_rapports(stats: dict, dossier: Path) -> tuple:
    """Écrit rapport.json et top_mots.csv dans le dossier donné."""
    dossier.mkdir(parents=True, exist_ok=True)
    chemin_json = dossier / "rapport.json"
    chemin_csv = dossier / "top_mots.csv"
    with open(chemin_json, "w", encoding="utf-8") as f:
        json.dump(stats, f, ensure_ascii=False, indent=2)
    # utf-8-sig : Excel ouvre correctement les accents
    with open(chemin_csv, "w", encoding="utf-8-sig", newline="") as f:
        ecrivain = csv.writer(f, delimiter=";")
        ecrivain.writerow(["rang", "mot", "occurrences"])
        for rang, (mot, compte) in enumerate(stats["top_mots"], start=1):
            ecrivain.writerow([rang, mot, compte])
    return chemin_json, chemin_csv


def afficher(stats: dict) -> None:
    print("\n========================================")
    print("Statistiques des données collectées")
    print("========================================")
    print(f"  Pages            : {stats['pages']}")
    print(f"  Paragraphes      : {stats['paragraphes']}")
    print(f"  Mots             : {stats['mots']}")
    print(f"  Mots uniques     : {stats['mots_uniques']}")
    if stats["lignes_malformees"]:
        print(f"  Lignes ignorées  : {stats['lignes_malformees']}")
    print("----------------------------------------")
    titre = "hors mots vides" if stats["mots_vides_retires"] else "tous les mots"
    print(f"Top {len(stats['top_mots'])} des mots ({titre}) :")
    for rang, (mot, compte) in enumerate(stats["top_mots"], start=1):
        print(f"  {rang:>3}. {mot} : {compte}")
    print("----------------------------------------")
    print(f"  Durée : {stats['duree_secondes']} s")
    print("========================================")


def principal() -> int:
    analyseur = argparse.ArgumentParser(description="Traitement Python du fichier JSONL collecté")
    analyseur.add_argument("fichier", help="Fichier JSONL produit par le collecteur")
    analyseur.add_argument("-n", "--top", type=int, default=20, help="Nombre de mots du top (défaut : 20)")
    analyseur.add_argument("--dossier-sortie", help="Où écrire rapport.json et top_mots.csv "
                                                    "(défaut : dossier du fichier)")
    analyseur.add_argument("--garder-mots-vides", action="store_true",
                           help="Ne pas retirer le, la, the, and... du top")
    arguments = analyseur.parse_args()

    chemin = Path(arguments.fichier)
    if not chemin.is_file():
        print(f"Erreur : fichier '{chemin}' introuvable.", file=sys.stderr)
        return 1

    stats = traiter(chemin, max(0, arguments.top), arguments.garder_mots_vides)
    afficher(stats)
    dossier = Path(arguments.dossier_sortie) if arguments.dossier_sortie else chemin.parent
    chemin_json, chemin_csv = ecrire_rapports(stats, dossier)
    print(f"Rapport : {chemin_json}")
    print(f"Top des mots : {chemin_csv}")
    return 0


if __name__ == "__main__":
    sys.exit(principal())
