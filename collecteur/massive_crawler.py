#!/usr/bin/env python3
"""
Robot d'exploration web asynchrone massif
Exploration web haute performance avec politesse, gestion d'erreurs et persistance.
"""

import argparse
import asyncio
import codecs
import concurrent.futures
import json
import math
import os
import re
import sys
import time
import urllib.parse
import urllib.robotparser
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse

import aiofiles
import aiohttp
from lxml import html

# Dépendances optionnelles pour les performances
try:
    import uvloop
    UVLOOP_DISPONIBLE = True
except ImportError:
    UVLOOP_DISPONIBLE = False

try:
    from fake_useragent import UserAgent
    FAKE_UA_DISPONIBLE = True
except ImportError:
    FAKE_UA_DISPONIBLE = False

try:
    from curl_cffi import requests as curl_requests
    CURL_CFFI_DISPONIBLE = True
except ImportError:
    CURL_CFFI_DISPONIBLE = False

# Paramètres de tracking supprimés lors de la normalisation d'URL
PARAMS_TRACKING = re.compile(r'^(utm_|fbclid|gclid|mc_cid|mc_eid|igshid|_ga)', re.IGNORECASE)

AGENT_UTILISATEUR_DEFAUT = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
    '(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36'
)

TAILLE_LOT_PERSISTANCE = 100

# CORRECTION : une déclaration XML en tête de page fait échouer lxml sur une str
DECLARATION_XML = re.compile(r'^\s*<\?xml[^>]*\?>', re.IGNORECASE)


def _domaine_racine(valeur: str) -> str:
    """'https://www.Example.com:443/x' ou 'www.example.com' -> 'example.com'."""
    valeur = valeur.strip().lower()
    hote = urlparse(valeur if '://' in valeur else '//' + valeur).hostname or valeur
    return hote[4:] if hote.startswith('www.') else hote
INTERVALLE_FLUSH_PERSISTANCE = 0.5

# CORRECTION ACCENTS : encodage déclaré dans la page (<meta charset> ou http-equiv)
CHARSET_META = re.compile(rb'<meta[^>]+charset\s*=\s*["\']?\s*([A-Za-z0-9_.:-]+)', re.IGNORECASE)
CHARSET_EN_TETE = re.compile(r'charset\s*=\s*["\']?\s*([A-Za-z0-9_.:-]+)', re.IGNORECASE)


def _encodage_valide(nom: Optional[str]) -> Optional[str]:
    """Nom d'encodage connu de Python, ou None. latin-1 est lu en cp1252 comme les navigateurs."""
    if not nom:
        return None
    try:
        nom = codecs.lookup(nom.strip()).name
    except LookupError:
        return None
    return 'cp1252' if nom in ('latin-1', 'iso8859-1', 'ascii') else nom


def decoder_page(octets: bytes, content_type: Optional[str]) -> str:
    """Décode une page comme un navigateur pour ne pas casser les accents.

    Ordre : BOM, charset de l'en-tête HTTP, <meta charset> de la page,
    UTF-8 strict, puis Windows-1252 (français des vieux sites).
    Avant, aiohttp prenait UTF-8 dès que l'en-tête ne donnait pas de charset,
    et les accents d'une page ISO-8859-1 devenaient des « � ».
    """
    if octets.startswith(codecs.BOM_UTF8):
        return octets[len(codecs.BOM_UTF8):].decode('utf-8', errors='replace')
    candidats = []
    if content_type:
        trouve = CHARSET_EN_TETE.search(content_type)
        if trouve:
            candidats.append(trouve.group(1))
    trouve = CHARSET_META.search(octets[:4096])
    if trouve:
        candidats.append(trouve.group(1).decode('ascii', 'ignore'))
    for nom in candidats:
        encodage = _encodage_valide(nom)
        if encodage:
            try:
                return octets.decode(encodage)
            except UnicodeDecodeError:
                continue
    try:
        return octets.decode('utf-8')
    except UnicodeDecodeError:
        return octets.decode('cp1252', errors='replace')


@dataclass
class ConfigurationCrawl:
    """Configuration du robot d'exploration."""
    urls_depart: List[str]
    profondeur_max: int = 3
    urls_max: int = 10000
    max_concurrence_par_domaine: int = 5
    max_concurrence_total: int = 100
    timeout: float = 30.0
    tentatives_reessai: int = 3
    delai_reessai: float = 1.0
    delai_max_apres: float = 60.0
    utiliser_proxies: bool = False
    liste_proxies: List[str] = field(default_factory=list)
    utiliser_uvloop: bool = True
    utiliser_curl_cffi: bool = False
    respecter_robots: bool = False
    fichier_sortie: str = "scraped_data.jsonl"
    fichier_visitees: str = "visited.txt"
    extensions_exclues: List[str] = field(default_factory=list)
    domaines_autorises: List[str] = field(default_factory=list)
    nettoyer_params_tracking: bool = True


@dataclass
class DonneesPage:
    """Données structurées extraites d'une page."""
    url: str
    titre: str
    paragraphes: List[str]
    liens: List[str]
    horodatage: str
    profondeur: int
    code_statut: int


class LimiteurDomaine:
    """Limiteur de débit par domaine pour garantir la politesse."""

    def __init__(self, max_concurrence: int):
        self.max_concurrence = max_concurrence
        self.semaphores: Dict[str, asyncio.Semaphore] = {}
        self.verrou = asyncio.Lock()

    async def acquérir(self, domaine: str):
        """Acquiert un slot pour le domaine donné."""
        async with self.verrou:
            if domaine not in self.semaphores:
                self.semaphores[domaine] = asyncio.Semaphore(self.max_concurrence)
        await self.semaphores[domaine].acquire()

    def liberer(self, domaine: str):
        """Libère un slot pour le domaine donné."""
        if domaine in self.semaphores:
            self.semaphores[domaine].release()


class CrawlerMassif:
    """Robot d'exploration web asynchrone haute performance."""

    def __init__(self, config: ConfigurationCrawl):
        self.config = config
        self.urls_visitees: Set[str] = set()
        # URLs déjà mises en file ou visitées : évite les doublons dans la file
        self.urls_vues: Set[str] = set()
        self.file_urls: asyncio.Queue = asyncio.Queue()
        self.file_persistance: asyncio.Queue = asyncio.Queue()
        self.limiteur_domaine = LimiteurDomaine(config.max_concurrence_par_domaine)
        self.semaphore_total = asyncio.Semaphore(config.max_concurrence_total)
        self.statistiques = {
            'pages_extraites': 0,
            'erreurs': 0,
            'octets_telecharges': 0,
            'debut': None,
        }
        self.session_aiohttp: Optional[aiohttp.ClientSession] = None
        self.session_curl = None
        self.agent_user = UserAgent() if FAKE_UA_DISPONIBLE else None
        self.indice_proxy = 0
        self.limite_atteinte = False
        self.parseurs_robots: Dict[str, urllib.robotparser.RobotFileParser] = {}
        self._executeur: Optional[concurrent.futures.ThreadPoolExecutor] = None
        # Domaines autorisés normalisés une seule fois (sans port ni "www.")
        self._domaines_autorises = {
            _domaine_racine(d) for d in (config.domaines_autorises or []) if d
        }

        # Chargement des URLs précédemment visitées
        self._charger_urls_visitees()
        self.urls_vues = set(self.urls_visitees)

    # ------------------------------------------------------------------
    # Persistance
    # ------------------------------------------------------------------

    def _charger_urls_visitees(self):
        """Charge les URLs visitées depuis le disque pour la reprise."""
        try:
            with open(self.config.fichier_visitees, 'r', encoding='utf-8') as f:
                self.urls_visitees = {ligne.strip() for ligne in f if ligne.strip()}
            print(f"{len(self.urls_visitees)} URLs précédemment visitées chargées")
        except FileNotFoundError:
            print("Aucune donnée de crawl précédente, démarrage à zéro")

    async def _travailleur_persistance(self):
        """Tâche d'écriture unique : regroupe les enregistrements JSONL et les URLs visitées.

        task_done() n'est appelé qu'après l'écriture effective sur disque, donc
        file_persistance.join() garantit qu'aucune donnée n'est perdue à l'arrêt.
        """
        lot_pages = []      # Enregistrements JSONL en attente d'écriture
        lot_visitees = []   # URLs visitées en attente d'écriture
        try:
            async with aiofiles.open(self.config.fichier_sortie, 'a', encoding='utf-8') as f_sortie, \
                       aiofiles.open(self.config.fichier_visitees, 'a', encoding='utf-8') as f_visitees:
                while True:
                    # CORRECTION : délai fixe. L'ancien calcul pouvait tomber à 0 après une
                    # pause de plus de 0,5 s ; wait_for(timeout=0) expire toujours, donc la
                    # file n'était plus jamais vidée (CPU à 100 %, données perdues à l'arrêt).
                    try:
                        element = await asyncio.wait_for(self.file_persistance.get(),
                                                         timeout=INTERVALLE_FLUSH_PERSISTANCE)
                    except asyncio.TimeoutError:
                        element = None

                    if element is not None:
                        genre, charge = element
                        if genre == 'page':
                            lot_pages.append(charge)
                        else:  # 'visitee'
                            lot_visitees.append(charge + '\n')

                    a_ecrire = (len(lot_pages) >= TAILLE_LOT_PERSISTANCE or
                                len(lot_visitees) >= TAILLE_LOT_PERSISTANCE or
                                (element is None and (lot_pages or lot_visitees)))
                    if a_ecrire:
                        if lot_pages:
                            await f_sortie.write(''.join(lot_pages))
                            for _ in range(len(lot_pages)):
                                self.file_persistance.task_done()
                            lot_pages.clear()
                        if lot_visitees:
                            await f_visitees.write(''.join(lot_visitees))
                            for _ in range(len(lot_visitees)):
                                self.file_persistance.task_done()
                            lot_visitees.clear()
                        await f_sortie.flush()
                        await f_visitees.flush()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"Erreur du travailleur de persistance : {e}")

    async def _enfiler_page(self, donnees_page: DonneesPage):
        """Met une page en file pour persistance asynchrone."""
        enregistrement = json.dumps(donnees_page.__dict__, ensure_ascii=False) + '\n'
        await self.file_persistance.put(('page', enregistrement))

    async def _enfiler_visitee(self, url: str):
        """Met une URL visitée en file pour persistance asynchrone."""
        await self.file_persistance.put(('visitee', url))

    # ------------------------------------------------------------------
    # Gestion des URLs
    # ------------------------------------------------------------------

    @staticmethod
    def _domaine_de(url: str) -> str:
        """Extrait le domaine d'une URL."""
        return urlparse(url).netloc.lower()

    def _normaliser_url(self, url: str, url_base: str) -> Optional[str]:
        """Normalise et résout une URL."""
        try:
            url_absolue = urljoin(url_base, url)
            parsee = urlparse(url_absolue)

            # Suppression du fragment
            parsee = parsee._replace(fragment='')

            # Normalisation du schéma et du domaine en minuscules
            parsee = parsee._replace(scheme=parsee.scheme.lower())
            parsee = parsee._replace(netloc=parsee.netloc.lower())

            # Suppression des paramètres de tracking
            if self.config.nettoyer_params_tracking and parsee.query:
                conserves = [(k, v) for k, v in parse_qsl(parsee.query, keep_blank_values=True)
                             if not PARAMS_TRACKING.match(k)]
                parsee = parsee._replace(query=urlencode(conserves))

            # Normalisation du slash final (conserver '/' racine)
            chemin = parsee.path
            if len(chemin) > 1 and chemin.endswith('/'):
                parsee = parsee._replace(path=chemin.rstrip('/'))

            return parsee.geturl()
        except Exception:
            return None

    def _url_valide(self, url: str) -> bool:
        """Vérifie si une URL doit être explorée selon les filtres."""
        if url in self.urls_vues:
            return False

        parsee = urlparse(url)

        # N'autoriser que HTTP/HTTPS
        if parsee.scheme not in ('http', 'https'):
            return False

        # Vérification des domaines autorisés
        if self.config.domaines_autorises:
            hote = (parsee.hostname or '').lower()
            if not any(hote == d or hote.endswith('.' + d) for d in self._domaines_autorises):
                return False

        # Vérification des extensions exclues
        if self.config.extensions_exclues:
            chemin_minuscule = parsee.path.lower()
            if any(chemin_minuscule.endswith(ext) for ext in self.config.extensions_exclues):
                return False

        return True

    # ------------------------------------------------------------------
    # Récupération
    # ------------------------------------------------------------------

    def _agent_utilisateur(self) -> str:
        """Retourne un User-Agent aléatoire."""
        if self.agent_user:
            try:
                return self.agent_user.random
            except Exception:
                pass
        return AGENT_UTILISATEUR_DEFAUT

    def _proxy_suivant(self) -> Optional[str]:
        """Retourne le proxy suivant de la rotation."""
        if not self.config.utiliser_proxies or not self.config.liste_proxies:
            return None
        proxy = self.config.liste_proxies[self.indice_proxy % len(self.config.liste_proxies)]
        self.indice_proxy += 1
        return proxy

    @staticmethod
    def _doit_reessayer(code_statut: int) -> bool:
        """Détermine si la requête doit être réessayée selon le code de statut."""
        return code_statut in {408, 429, 500, 502, 503, 504}

    @staticmethod
    def _delai_backoff(tentative: int, base: float) -> float:
        """Backoff exponentiel avec jitter."""
        return base * (2 ** tentative) + (time.monotonic() % 0.25)

    @staticmethod
    def _delai_reessai_pour(tentative: int, delai_apres: Optional[str], config: ConfigurationCrawl) -> float:
        """Calcule le délai en tenant compte de Retry-After si présent."""
        if delai_apres:
            try:
                delai = float(delai_apres)
                if math.isfinite(delai) and delai >= 0:
                    return min(delai, config.delai_max_apres)
            except ValueError:
                pass
        return CrawlerMassif._delai_backoff(tentative, config.delai_reessai)

    async def _recuperer_page_aiohttp(self, url: str) -> Tuple[int, Optional[str], Optional[str]]:
        """Récupère une page avec aiohttp. Retourne (statut, contenu, delai_apres)."""
        proxy = self._proxy_suivant()
        en_tetes = {
            'User-Agent': self._agent_utilisateur(),
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
        }

        async with self.session_aiohttp.get(
            url,
            headers=en_tetes,
            proxy=proxy,
            timeout=aiohttp.ClientTimeout(total=self.config.timeout),
            allow_redirects=True,
        ) as reponse:
            statut = reponse.status
            delai_apres = reponse.headers.get('Retry-After')
            if statut == 200:
                if 'html' not in reponse.headers.get('Content-Type', 'text/html').lower():
                    return statut, None, delai_apres  # CORRECTION : pas une page HTML
                contenu = decoder_page(await reponse.read(), reponse.headers.get('Content-Type'))
                return statut, contenu, delai_apres
            return statut, None, delai_apres

    async def _recuperer_page_curl(self, url: str) -> Tuple[int, Optional[str], Optional[str]]:
        """Récupère une page avec curl_cffi (impersonation d'empreinte TLS)."""
        proxy = self._proxy_suivant()
        en_tetes = {
            'User-Agent': self._agent_utilisateur(),
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
        }
        parametres = {}
        if proxy:
            parametres['proxies'] = {'http': proxy, 'https': proxy}
        reponse = await self.session_curl.get(
            url,
            headers=en_tetes,
            timeout=self.config.timeout,
            impersonate='chrome',
            allow_redirects=True,
            **parametres,
        )
        statut = reponse.status_code
        delai_apres = reponse.headers.get('Retry-After')
        if statut == 200:
            if 'html' not in (reponse.headers.get('Content-Type') or 'text/html').lower():
                return statut, None, delai_apres  # CORRECTION : pas une page HTML
            return statut, decoder_page(reponse.content, reponse.headers.get('Content-Type')), delai_apres
        return statut, None, delai_apres

    async def _recuperer_page(self, url: str) -> Tuple[int, Optional[str]]:
        """Récupère une page avec gestion d'erreurs et réessais."""
        domaine = self._domaine_de(url)
        utiliser_curl = (
            self.config.utiliser_curl_cffi
            and CURL_CFFI_DISPONIBLE
            and self.session_curl is not None
        )

        for tentative in range(self.config.tentatives_reessai):
            await self.limiteur_domaine.acquérir(domaine)
            await self.semaphore_total.acquire()
            try:
                try:
                    if utiliser_curl:
                        statut, contenu, delai_apres = await self._recuperer_page_curl(url)
                    else:
                        statut, contenu, delai_apres = await self._recuperer_page_aiohttp(url)
                except asyncio.TimeoutError:
                    statut, contenu, delai_apres = 408, None, None
                except Exception:
                    # Erreurs réseau, erreurs curl_cffi, etc.
                    statut, contenu, delai_apres = 0, None, None

                if statut == 200 and contenu is not None:
                    self.statistiques['octets_telecharges'] += len(contenu)
                    return statut, contenu

                # statut 0 = échec de transport ; toujours réessayable
                reessayable = statut == 0 or self._doit_reessayer(statut)
                if not reessayable or tentative == self.config.tentatives_reessai - 1:
                    return (408 if statut == 408 else statut), None

                delai = self._delai_reessai_pour(tentative, delai_apres, self.config)
            finally:
                # Libération toujours effectuée des slots de politesse
                self.limiteur_domaine.liberer(domaine)
                self.semaphore_total.release()

            # Attente en dehors de la sémaphore pour garder les slots disponibles
            await asyncio.sleep(delai)

        return 0, None

    # ------------------------------------------------------------------
    # robots.txt
    # ------------------------------------------------------------------

    async def _robots_autorise(self, url: str) -> bool:
        """Vérifie robots.txt pour le domaine de l'URL (en cache par domaine)."""
        if not self.config.respecter_robots:
            return True

        domaine = self._domaine_de(url)
        if domaine not in self.parseurs_robots:
            parseur = urllib.robotparser.RobotFileParser()
            # CORRECTION : même schéma que la page (avant : toujours https)
            url_robots = f"{urlparse(url).scheme}://{domaine}/robots.txt"
            parseur.set_url(url_robots)
            try:
                async with self.session_aiohttp.get(
                    url_robots,
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as reponse:
                    if reponse.status == 200:
                        texte = await reponse.text()
                        parseur.parse(texte.splitlines())
                    else:
                        parseur.parse([])  # Pas de robots.txt -> tout autoriser
            except Exception:
                parseur.parse([])
            self.parseurs_robots[domaine] = parseur

        parseur = self.parseurs_robots[domaine]
        try:
            return parseur.can_fetch(self._agent_utilisateur(), url)
        except Exception:
            return True

    # ------------------------------------------------------------------
    # Extraction de contenu (CPU-bound, exécutée dans un pool de threads)
    # ------------------------------------------------------------------

    def _extraire_contenu(self, contenu_html: str, url: str) -> DonneesPage:
        """Extrait le contenu structuré d'une page HTML."""
        try:
            arbre = html.fromstring(DECLARATION_XML.sub('', contenu_html, count=1))

            noeuds_titre = arbre.xpath('//title/text()')
            titre = noeuds_titre[0].strip() if noeuds_titre else "Pas de titre"

            # CORRECTION : un élément <p> = un paragraphe (avant : un fragment de texte
            # par balise, donc un <p> contenant un lien comptait pour 3 paragraphes)
            paragraphes = [' '.join(p.text_content().split()) for p in arbre.xpath('//p')]
            paragraphes = [p for p in paragraphes if p]

            liens = arbre.xpath('//a/@href')
            liens_normalises = []
            for lien in liens:
                normalise = self._normaliser_url(lien, url)
                if normalise and self._url_valide(normalise):
                    liens_normalises.append(normalise)
            liens_normalises = list(dict.fromkeys(liens_normalises))

            return DonneesPage(
                url=url,
                titre=titre,
                paragraphes=paragraphes,
                liens=liens_normalises,
                horodatage=datetime.now(timezone.utc).isoformat(),
                profondeur=0,  # défini par l'appelant
                code_statut=200,
            )
        except Exception:
            return DonneesPage(
                url=url,
                titre="Erreur de parsing de la page",
                paragraphes=[],
                liens=[],
                horodatage=datetime.now(timezone.utc).isoformat(),
                profondeur=0,
                code_statut=0,
            )

    # ------------------------------------------------------------------
    # Boucle de crawl
    # ------------------------------------------------------------------

    async def _traiter_url(self, url: str, profondeur: int):
        """Traite une URL : récupère, extrait et met en file les nouvelles URLs."""
        if self.limite_atteinte or profondeur > self.config.profondeur_max:
            return

        if self.config.respecter_robots and not await self._robots_autorise(url):
            self.urls_visitees.add(url)
            await self._enfiler_visitee(url)
            return

        statut, contenu = await self._recuperer_page(url)

        self.urls_visitees.add(url)
        await self._enfiler_visitee(url)

        if statut == 200 and contenu:
            donnees_page = await asyncio.get_running_loop().run_in_executor(
                self._executeur, self._extraire_contenu, contenu, url
            )
            donnees_page.profondeur = profondeur
            donnees_page.code_statut = statut

            await self._enfiler_page(donnees_page)
            self.statistiques['pages_extraites'] += 1

            for lien in donnees_page.liens:
                if profondeur + 1 <= self.config.profondeur_max and self._url_valide(lien):
                    self.urls_vues.add(lien)
                    await self.file_urls.put((lien, profondeur + 1))
        else:
            self.statistiques['erreurs'] += 1

        if len(self.urls_visitees) >= self.config.urls_max:
            self.limite_atteinte = True

    async def _suivre_progres(self):
        """Affiche les statistiques de progression en temps réel."""
        while True:
            await asyncio.sleep(5)
            if self.statistiques['debut']:
                ecoule = time.time() - self.statistiques['debut']
                debit = self.statistiques['pages_extraites'] / ecoule if ecoule > 0 else 0
                mo = self.statistiques['octets_telecharges'] / (1024 * 1024)
                print(f"\rProgression : {self.statistiques['pages_extraites']} pages | "
                      f"Erreurs : {self.statistiques['erreurs']} | "
                      f"Débit : {debit:.2f} pages/s | "
                      f"Téléchargé : {mo:.1f} Mo | "
                      f"File : {self.file_urls.qsize()}", end='', flush=True)

    async def executer(self):
        """Boucle principale d'exploration."""
        connecteur = aiohttp.TCPConnector(
            limit=self.config.max_concurrence_total,
            limit_per_host=self.config.max_concurrence_par_domaine,
            ttl_dns_cache=300,
        )
        timeout_session = aiohttp.ClientTimeout(total=self.config.timeout)
        self.session_aiohttp = aiohttp.ClientSession(connector=connecteur, timeout=timeout_session)

        if self.config.utiliser_curl_cffi:
            if CURL_CFFI_DISPONIBLE:
                self.session_curl = curl_requests.AsyncSession()
                print("Utilisation de curl_cffi pour l'impersonation TLS")
            else:
                print("Attention : --use-curl-cffi demandé mais curl_cffi n'est pas installé")

        # Pool de threads dédié au parsing HTML (CPU-bound)
        self._executeur = concurrent.futures.ThreadPoolExecutor(
            max_workers=min(32, (os.cpu_count() or 4) * 2)
        )

        # Crawl neuf (pas de reprise) : tronquer les sorties. Reprise : ajouter.
        if not self.urls_visitees:
            for chemin in (self.config.fichier_sortie, self.config.fichier_visitees):
                with open(chemin, 'w', encoding='utf-8'):
                    pass

        # Amorçage de la file avec les URLs de départ
        for url in self.config.urls_depart:
            normalisee = self._normaliser_url(url, url)
            if normalisee and self._url_valide(normalisee):
                self.urls_vues.add(normalisee)
                await self.file_urls.put((normalisee, 0))

        if self.file_urls.empty():
            print("Rien à explorer : les URLs de départ sont déjà dans "
                  f"{self.config.fichier_visitees}. La file d'URLs n'est pas sauvegardée, "
                  "donc une reprise ne peut pas continuer. Supprimez ce fichier ou "
                  "utilisez un autre --visited / --output.")

        self.statistiques['debut'] = time.time()

        tache_persistance = asyncio.create_task(self._travailleur_persistance())
        tache_monitor = asyncio.create_task(self._suivre_progres())
        travailleurs = [
            asyncio.create_task(self._travailleur())
            for _ in range(self.config.max_concurrence_total)
        ]

        try:
            await self.file_urls.join()
        finally:
            for travailleur in travailleurs:
                travailleur.cancel()
            tache_monitor.cancel()

            # Laisser la file de persistance se vider avant l'arrêt de l'écrivain
            try:
                await asyncio.wait_for(self.file_persistance.join(), timeout=30)
            except Exception:
                pass

            tache_persistance.cancel()
            try:
                await tache_persistance
            except (asyncio.CancelledError, Exception):
                pass

            if self.session_curl is not None:
                try:
                    await self.session_curl.close()
                except Exception:
                    pass
            await self.session_aiohttp.close()
            if self._executeur is not None:
                self._executeur.shutdown(wait=False)

        ecoule = time.time() - self.statistiques['debut']
        debit = self.statistiques['pages_extraites'] / ecoule if ecoule > 0 else 0

        print(f"\n\nExploration terminée !")
        print(f"Total de pages extraites : {self.statistiques['pages_extraites']}")
        print(f"Total d'erreurs : {self.statistiques['erreurs']}")
        print(f"Temps total : {ecoule:.2f} secondes")
        print(f"Débit moyen : {debit:.2f} pages/s")
        print(f"Données enregistrées dans : {self.config.fichier_sortie}")
        print(f"URLs visitées enregistrées dans : {self.config.fichier_visitees}")

    async def _travailleur(self):
        """Travailleur qui traite les URLs de la file."""
        while True:
            try:
                url, profondeur = await self.file_urls.get()

                if self.limite_atteinte or url in self.urls_visitees:
                    self.file_urls.task_done()
                    continue

                try:
                    await self._traiter_url(url, profondeur)
                finally:
                    self.file_urls.task_done()

            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Erreur du travailleur : {e}")
                try:
                    self.file_urls.task_done()
                except ValueError:
                    pass


def principal():
    """Point d'entrée principal."""
    analyseur = argparse.ArgumentParser(description='Robot d\'exploration web asynchrone massif')
    analyseur.add_argument('urls', nargs='+', help='URLs de départ')
    analyseur.add_argument('--max-depth', type=int, default=3, help='Profondeur maximale de crawl')
    analyseur.add_argument('--max-urls', type=int, default=10000, help='Nombre maximum d\'URLs à explorer')
    analyseur.add_argument('--max-concurrent', type=int, default=100, help='Requêtes simultanées totales max')
    analyseur.add_argument('--max-per-domain', type=int, default=5, help='Requêtes simultanées max par domaine')
    analyseur.add_argument('--timeout', type=float, default=30.0, help='Timeout des requêtes en secondes')
    analyseur.add_argument('--retry-attempts', type=int, default=3, help='Nombre de tentatives de réessai')
    analyseur.add_argument('--retry-delay', type=float, default=1.0, help='Délai de base du backoff en secondes')
    analyseur.add_argument('--output', default='scraped_data.jsonl', help='Fichier JSONL de sortie')
    analyseur.add_argument('--visited', default='visited.txt', help='Fichier des URLs visitées')
    analyseur.add_argument('--no-uvloop', action='store_true', help='Désactiver uvloop même s\'il est disponible')
    analyseur.add_argument('--use-curl-cffi', action='store_true', help='Utiliser curl_cffi pour l\'impersonation TLS')
    analyseur.add_argument('--respect-robots', action='store_true', help='Respecter robots.txt')
    analyseur.add_argument('--no-strip-tracking', action='store_true', help='Conserver les paramètres de tracking dans les URLs')
    analyseur.add_argument('--proxies', nargs='+', help='Liste d\'URLs de proxies')
    analyseur.add_argument('--allowed-domains', nargs='+', help='Domaines autorisés (liste blanche)')

    arguments = analyseur.parse_args()

    extensions_exclues = ['.pdf', '.jpg', '.jpeg', '.png', '.gif', '.zip', '.tar', '.gz',
                          '.mp3', '.mp4', '.avi', '.mov', '.exe', '.dmg', '.iso',
                          '.css', '.js', '.woff', '.woff2']

    config = ConfigurationCrawl(
        urls_depart=arguments.urls,
        profondeur_max=arguments.max_depth,
        urls_max=arguments.max_urls,
        max_concurrence_par_domaine=arguments.max_per_domain,
        max_concurrence_total=arguments.max_concurrent,
        timeout=arguments.timeout,
        tentatives_reessai=arguments.retry_attempts,
        delai_reessai=arguments.retry_delay,
        utiliser_proxies=arguments.proxies is not None,
        liste_proxies=arguments.proxies or [],
        utiliser_uvloop=not arguments.no_uvloop and UVLOOP_DISPONIBLE,
        utiliser_curl_cffi=arguments.use_curl_cffi,
        respecter_robots=arguments.respect_robots,
        fichier_sortie=arguments.output,
        fichier_visitees=arguments.visited,
        extensions_exclues=extensions_exclues,
        domaines_autorises=arguments.allowed_domains,
        nettoyer_params_tracking=not arguments.no_strip_tracking,
    )

    if config.utiliser_uvloop:
        print("Utilisation d'uvloop pour des performances accrues")
        uvloop.install()

    crawler = CrawlerMassif(config)

    try:
        asyncio.run(crawler.executer())
    except KeyboardInterrupt:
        print("\nExploration interrompue par l'utilisateur")
        sys.exit(0)


if __name__ == '__main__':
    principal()
