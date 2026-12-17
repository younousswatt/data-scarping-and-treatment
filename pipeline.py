#!/usr/bin/env python3
"""
Lanceur unique : collecte puis traitement, sans étape manuelle entre les deux.

Mode interactif (double-clic sur lancer.bat / lancer.sh, ou sans argument) :
    python pipeline.py
    -> demande le lien, puis les paramètres (Entrée = valeur par défaut)

Mode direct (scripts, tâches planifiées) :
    python pipeline.py https://exemple.com --max-pages 500 --profondeur 2 -y

Chaque exécution crée un dossier resultats/<site>_<date>/ contenant :
    donnees.jsonl   pages collectées
    visitees.txt    URLs visitées
    rapport.json    statistiques
    top_mots.csv    top des mots (ouvrable dans Excel)
    rapport_cpp.txt sortie du processeur C++ (si --moteur cpp ou les-deux)
"""

import argparse
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

RACINE = Path(__file__).resolve().parent
COLLECTEUR = RACINE / "collecteur" / "massive_crawler.py"
TRAITEMENT = RACINE / "processeur" / "traitement.py"
NOM_BINAIRE_CPP = "parallel_jsonl_processor" + (".exe" if os.name == "nt" else "")
EMPLACEMENTS_CPP = [
    RACINE / "processeur" / "bin" / NOM_BINAIRE_CPP,
    RACINE / "processeur" / "build" / NOM_BINAIRE_CPP,
    RACINE / "processeur" / "build" / "Release" / NOM_BINAIRE_CPP,  # MSVC
]

# Valeurs par défaut prudentes : rapides à tester, polies envers le site visé
DEFAUTS = {
    "profondeur": 2,
    "max_pages": 200,
    "concurrence": 20,
    "par_domaine": 2,
    "timeout": 20.0,
    "top": 20,
}


# ----------------------------------------------------------------------
# Saisie
# ----------------------------------------------------------------------

def demander(question: str, defaut, convertir=str, valider=None):
    """Pose une question ; Entrée garde la valeur par défaut."""
    while True:
        saisie = input(f"{question} [{defaut}] : ").strip()
        if not saisie:
            return defaut
        try:
            valeur = convertir(saisie)
        except ValueError:
            print("  Valeur invalide, recommencez.")
            continue
        if valider and not valider(valeur):
            print("  Valeur hors limites, recommencez.")
            continue
        return valeur


def demander_oui_non(question: str, defaut: bool) -> bool:
    indice = "O/n" if defaut else "o/N"
    while True:
        saisie = input(f"{question} [{indice}] : ").strip().lower()
        if not saisie:
            return defaut
        if saisie in ("o", "oui", "y", "yes"):
            return True
        if saisie in ("n", "non", "no"):
            return False
        print("  Répondez o ou n.")


def url_valide(url: str) -> bool:
    """http(s) avec un vrai nom d'hôte (exemple.com, localhost ou adresse IP)."""
    try:
        parsee = urlparse(url)
        hote = parsee.hostname or ""
        parsee.port  # lève ValueError si le port est invalide
    except ValueError:
        return False
    return parsee.scheme in ("http", "https") and ("." in hote or hote == "localhost")


def completer_url(url: str) -> str:
    url = url.strip()
    if url and "://" not in url:
        url = "https://" + url
    return url


def parametres_interactifs(args: argparse.Namespace) -> argparse.Namespace:
    print("=" * 56)
    print(" Collecte + traitement automatique")
    print(" (Entrée = valeur par défaut entre crochets)")
    print("=" * 56)
    while not args.urls:
        url = completer_url(input("Lien du site à explorer : "))
        if url_valide(url):
            args.urls = [url]
        else:
            print("  Lien invalide. Exemple : https://exemple.com")

    while True:
        url = completer_url(input("Autre lien de départ (Entrée pour continuer) : "))
        if not url:
            break
        if url_valide(url):
            args.urls.append(url)
        else:
            print("  Lien invalide, ignoré.")

    positif = lambda v: v > 0  # noqa: E731
    args.profondeur = demander("Profondeur (clics depuis la page de départ)", args.profondeur, int,
                               lambda v: v >= 0)
    args.max_pages = demander("Nombre maximum de pages", args.max_pages, int, positif)
    args.concurrence = demander("Requêtes simultanées au total", args.concurrence, int, positif)
    args.par_domaine = demander("Requêtes simultanées par site", args.par_domaine, int, positif)
    args.top = demander("Nombre de mots dans le top", args.top, int, lambda v: v >= 0)
    args.robots = demander_oui_non("Respecter robots.txt du site", args.robots)
    args.tous_domaines = demander_oui_non("Suivre les liens vers d'autres sites", args.tous_domaines)
    return args


# ----------------------------------------------------------------------
# Étapes
# ----------------------------------------------------------------------

def nom_dossier(url: str) -> str:
    hote = (urlparse(url).hostname or "site").replace("www.", "", 1)
    hote = "".join(c if c.isalnum() or c in "-." else "_" for c in hote)
    return f"{hote}_{datetime.now():%Y%m%d-%H%M%S}"


def executer(commande: list, etape: str) -> int:
    """Lance une étape ; Ctrl+C arrête l'étape proprement et passe à la suite."""
    print(f"\n>>> {etape}")
    processus = subprocess.Popen(commande, cwd=RACINE)
    try:
        return processus.wait()
    except KeyboardInterrupt:
        # Le Ctrl+C a aussi été reçu par l'enfant : on lui laisse le temps
        # d'écrire ce qu'il a déjà collecté.
        print("\nInterruption demandée, enregistrement des données déjà collectées...")
        try:
            return processus.wait(timeout=60)
        except (KeyboardInterrupt, subprocess.TimeoutExpired):
            processus.kill()
            return processus.wait()


def trouver_binaire_cpp():
    for chemin in EMPLACEMENTS_CPP:
        if chemin.is_file():
            return chemin
    trouve = shutil.which(NOM_BINAIRE_CPP)
    return Path(trouve) if trouve else None


def lancer_collecte(args, dossier: Path) -> Path:
    sortie = dossier / "donnees.jsonl"
    commande = [
        sys.executable, str(COLLECTEUR), *args.urls,
        "--max-depth", str(args.profondeur),
        "--max-urls", str(args.max_pages),
        "--max-concurrent", str(args.concurrence),
        "--max-per-domain", str(args.par_domaine),
        "--timeout", str(args.timeout),
        "--output", str(sortie),
        "--visited", str(dossier / "visitees.txt"),
    ]
    if args.robots:
        commande.append("--respect-robots")
    if not args.tous_domaines:
        # Le collecteur suit tous les liens par défaut ; le lanceur le garde sur les sites donnés
        hotes = sorted({urlparse(u).hostname for u in args.urls if urlparse(u).hostname})
        if hotes:
            commande += ["--allowed-domains", *hotes]
    code = executer(commande, f"Étape 1/2 : collecte ({', '.join(args.urls)})")
    if code not in (0, None):
        print(f"La collecte s'est arrêtée avec le code {code}.")
    return sortie


def lancer_traitement(args, fichier: Path, dossier: Path) -> int:
    if args.moteur in ("python", "les-deux"):
        commande = [sys.executable, str(TRAITEMENT), str(fichier), "-n", str(args.top),
                    "--dossier-sortie", str(dossier)]
        code = executer(commande, "Étape 2/2 : traitement (Python)")
        if code != 0:
            return code

    if args.moteur in ("cpp", "les-deux"):
        binaire = trouver_binaire_cpp()
        if binaire is None:
            print("\nProcesseur C++ introuvable (voir README.md pour le compiler une fois).")
            return 0 if args.moteur == "les-deux" else 1
        print(f"\n>>> Traitement C++ ({binaire.name})")
        resultat = subprocess.run([str(binaire), str(fichier), "-n", str(args.top)],
                                  cwd=RACINE, capture_output=True, text=True,
                                  encoding="utf-8", errors="replace")
        print(resultat.stdout)
        if resultat.stderr:
            print(resultat.stderr, file=sys.stderr)
        (dossier / "rapport_cpp.txt").write_text(resultat.stdout, encoding="utf-8")
        return resultat.returncode
    return 0


# ----------------------------------------------------------------------
# Point d'entrée
# ----------------------------------------------------------------------

def construire_analyseur() -> argparse.ArgumentParser:
    a = argparse.ArgumentParser(description="Collecte puis traitement en une seule commande")
    a.add_argument("urls", nargs="*", help="Lien(s) de départ (demandés si absents)")
    a.add_argument("--profondeur", type=int, default=DEFAUTS["profondeur"])
    a.add_argument("--max-pages", type=int, default=DEFAUTS["max_pages"])
    a.add_argument("--concurrence", type=int, default=DEFAUTS["concurrence"])
    a.add_argument("--par-domaine", type=int, default=DEFAUTS["par_domaine"])
    a.add_argument("--timeout", type=float, default=DEFAUTS["timeout"])
    a.add_argument("-n", "--top", type=int, default=DEFAUTS["top"])
    a.add_argument("--sans-robots", dest="robots", action="store_false",
                   help="Ne pas respecter robots.txt (déconseillé)")
    a.add_argument("--tous-domaines", action="store_true",
                   help="Suivre les liens vers d'autres sites")
    a.add_argument("--moteur", choices=["python", "cpp", "les-deux"], default="python",
                   help="Moteur de traitement (défaut : python, aucune compilation)")
    a.add_argument("--sortie", default=str(RACINE / "resultats"),
                   help="Dossier parent des résultats (défaut : resultats/)")
    a.add_argument("-y", "--oui", action="store_true",
                   help="Ne rien demander : liens en argument, valeurs par défaut")
    return a


def principal() -> int:
    args = construire_analyseur().parse_args()
    args.urls = [completer_url(u) for u in args.urls]
    invalides = [u for u in args.urls if not url_valide(u)]
    if invalides:
        print(f"Lien(s) invalide(s) : {', '.join(invalides)}")
        return 2

    interactif = not args.oui
    if interactif:
        args = parametres_interactifs(args)
    elif not args.urls:
        print("Avec -y, donnez au moins un lien. Exemple : python pipeline.py https://exemple.com -y")
        return 2

    dossier = Path(args.sortie) / nom_dossier(args.urls[0])
    dossier.mkdir(parents=True, exist_ok=True)

    fichier = lancer_collecte(args, dossier)
    if not fichier.is_file() or fichier.stat().st_size == 0:
        print("\nAucune page collectée : rien à traiter. Vérifiez le lien et votre connexion.")
        return 1

    code = lancer_traitement(args, fichier, dossier)
    print(f"\nTerminé. Résultats dans : {dossier}")
    if interactif and os.name == "nt":
        try:
            os.startfile(dossier)  # ouvre le dossier dans l'Explorateur
        except OSError:
            pass
    return code


if __name__ == "__main__":
    # Ctrl+C pendant les questions : sortie propre sans trace d'erreur
    try:
        sys.exit(principal())
    except KeyboardInterrupt:
        print("\nAnnulé.")
        sys.exit(130)
    except EOFError:
        print("\nEntrée fermée, annulé.")
        sys.exit(1)
