# Pipeline Haute Performance de Collecte et Traitement de Données

Pipeline de bout en bout pour la collecte massive de données web et leur traitement parallèle en C++. Le système ingère des millions de pages, les stocke efficacement, puis les analyse à une vitesse proche de la bande passante mémoire.

**Auteur :** Younouss WATT — Étudiant en ingénierie IA

## Architecture

```
High-performence-pipeline-for-data-scarping-and-treatment/
├── collecteur/
│   ├── massive_crawler.py            # Robot d'exploration Python asynchrone
│   └── requirements.txt              # Dépendances Python
├── processeur/
│   ├── parallel_jsonl_processor.cpp  # Processeur C++ parallèle
│   └── CMakeLists.txt                # Configuration de compilation C++
└── README.md                         # Documentation
```

## Composants

### 1. Collecteur — Robot d'exploration asynchrone

- Architecture 100 % asynchrone (`asyncio` + `aiohttp`) pour des milliers de connexions simultanées
- Déduplication stricte : ensemble `seen` anti-doublons dans la file d'attente
- Politesse intelligente : limitation des requêtes par domaine (configurable)
- Gestion robuste des erreurs : backoff exponentiel avec jitter, `Retry-After`, timeouts
- Rotation d'empreintes : User-Agent aléatoire + proxies rotatifs optionnels
- `--use-curl-cffi` : impersonation TLS (fingerprint navigateur)
- `--respect-robots` : respect de `robots.txt` (cache par domaine)
- Normalisation d'URLs : minuscules, sans fragment, paramètres de tracking (`utm_*`, `gclid`…) supprimés
- Filtrage des URLs : exclusion des extensions lourdes (.pdf, .jpg, .zip, .css, .js)
- Deep crawling paramétrable : profondeur et nombre max d'URLs configurables
- Persistance par lots asynchrone (JSONL + `visited.txt`) avec reprise en mode append
- Extraction structurée : titre, paragraphes, liens, horodatage — parsing `lxml` dans un pool de threads
- Monitoring temps réel : débit, volume téléchargé, taille de file
- Arrêt propre : `Ctrl+C` vide la file de persistance avant fermeture
- Extension optionnelle : `uvloop` (Linux/macOS)

### 2. Processeur — C++ parallèle

- Chargement zéro-copie : `mmap()` natif (Windows/Linux/macOS) avec repli en mémoire
- Parsing JSON ultra-rapide : simdjson (>10 Go/s avec SIMD AVX2/NEON)
- Découpage automatique en blocs contigus alignés sur les fins de ligne (aucune ligne dupliquée)
- Parallélisme CPU massif : OpenMP avec répartition statique
- Structures thread-local : aucun mutex pendant le traitement
- Tokenisation ASCII rapide : buffer réutilisé par thread, pas d'`istringstream`
- Chargement unique du fichier partagé entre le mode parallèle et la référence séquentielle
- Traitement analytique :
  - Comptage pages, paragraphes, mots, lignes malformées
  - Fréquence des mots (ignore < 3 caractères, minuscules)
  - Top N des mots les plus fréquents (option `-n`)
- Fusion sans verrou des statistiques après traitement parallèle
- Métriques : temps, débit Mo/s, speedup, efficacité
- Résilience : les lignes JSON malformées sont ignorées

## Installation

### Prérequis

**Python (3.10+) :**
```bash
pip install -r collecteur/requirements.txt
# Optionnel (Linux/macOS, event loop ~2x plus rapide) :
pip install uvloop
```

**C++ (GCC/Clang/MSVC) :**
- C++17 ou supérieur
- Support OpenMP
- CMake 3.15+

**simdjson :**
Cloné automatiquement par CMake, ou manuellement :
```bash
git clone --depth 1 --branch v3.6.0 https://github.com/simdjson/simdjson.git
```

### Compilation C++

**Avec CMake (recommandé) :**
```bash
cd processeur
mkdir build && cd build
cmake ..
make -j$(nproc)
```

**Compilation manuelle (Linux/macOS) :**
```bash
g++ -O3 -march=native -fopenmp -std=c++17 \
    -I./simdjson/include \
    -L./simdjson/build \
    parallel_jsonl_processor.cpp -lsimdjson -o parallel_jsonl_processor
```

**Compilation manuelle (Windows avec MSVC) :**
```cmd
cl.exe /O2 /arch:AVX2 /openmp /std:c++17 /I.\simdjson\include parallel_jsonl_processor.cpp /link simdjson.lib
```

## Utilisation

### Robot d'exploration Python

**Usage basique :**
```bash
python collecteur/massive_crawler.py https://example.com
```

**Options avancées :**
```bash
python collecteur/massive_crawler.py https://example.com https://example2.com \
    --max-depth 3 \
    --max-urls 10000 \
    --max-concurrent 100 \
    --max-per-domain 5 \
    --timeout 30.0 \
    --retry-attempts 3 \
    --retry-delay 1.0 \
    --respect-robots \
    --output scraped_data.jsonl \
    --visited visited.txt \
    --allowed-domains example.com example2.com \
    --proxies http://proxy1:8080 http://proxy2:8080
```

**Options :**
- `--max-depth N` : Profondeur maximale de crawl (défaut : 3)
- `--max-urls N` : Nombre maximum d'URLs à explorer (défaut : 10000)
- `--max-concurrent N` : Requêtes simultanées totales (défaut : 100)
- `--max-per-domain N` : Requêtes simultanées par domaine (défaut : 5)
- `--timeout N` : Timeout en secondes (défaut : 30.0)
- `--retry-attempts N` : Nombre de tentatives (défaut : 3)
- `--retry-delay N` : Délai de base du backoff exponentiel (défaut : 1.0)
- `--respect-robots` : Respecter robots.txt
- `--no-strip-tracking` : Conserver les paramètres de tracking dans les URLs
- `--output FILE` : Fichier JSONL de sortie (défaut : scraped_data.jsonl)
- `--visited FILE` : Fichier des URLs visitées (défaut : visited.txt)
- `--no-uvloop` : Désactiver uvloop
- `--use-curl-cffi` : Utiliser curl_cffi pour l'impersonation TLS
- `--proxies URL1 URL2` : Liste de proxies rotatifs
- `--allowed-domains DOM1 DOM2` : Domaines autorisés (liste blanche)

### Processeur C++

**Usage basique :**
```bash
./processeur/build/parallel_jsonl_processor scraped_data.jsonl
```

**Avec un nombre de threads spécifique :**
```bash
./processeur/build/parallel_jsonl_processor scraped_data.jsonl -t 8
```

**Top 20 mots :**
```bash
./processeur/build/parallel_jsonl_processor scraped_data.jsonl -n 20
```

**Options :**
- `-t, --threads N` : Nombre de threads (défaut : tous les cœurs disponibles)
- `-n, --top N` : Nombre de mots fréquents affichés (défaut : 10)
- `-s, --sequential` : Exécuter uniquement la référence séquentielle
- `-h, --help` : Afficher l'aide

## Exemple complet

1. **Lancer le robot d'exploration :**
```bash
python collecteur/massive_crawler.py https://en.wikipedia.org/wiki/Main_Page \
    --max-depth 2 \
    --max-urls 5000 \
    --max-concurrent 50 \
    --max-per-domain 3 \
    --output wikipedia_data.jsonl
```

2. **Traiter les données avec C++ :**
```bash
./processeur/build/parallel_jsonl_processor wikipedia_data.jsonl -t 8
```

## Métriques de performance

### Cible — Robot d'exploration
- **Débit :** > 10 000 pages/minute (connexion rapide)
- **Connexions simultanées :** des milliers de connexions TCP
- **Utilisation CPU :** faible (I/O bound)

### Cible — Processeur C++
- **Parsing JSON :** > 1 Go/s sur processeur moderne 8 cœurs
- **Scalabilité :** speedup > 7.5x sur 8 cœurs (efficacité > 93 %)
- **Mémoire :** chargement zéro-copie via mmap

### Exemple de sortie
```
========================================
Statistiques de traitement JSONL
========================================
Mode : Parallele (OpenMP)
Threads : 8
----------------------------------------
Statistiques de contenu :
  Pages traitees au total : 4521
  Paragraphes au total : 28453
  Mots au total : 342890
  Mots uniques : 18456
----------------------------------------
Top 10 des mots les plus frequents :
  1. "the": 28453
  2. "and": 19234
  3. "of": 15678
  4. "to": 12345
  5. "in": 10234
  6. "a": 9876
  7. "is": 8765
  8. "for": 7654
  9. "that": 6543
  10. "with": 5432
----------------------------------------
Metriques de performance :
  Temps de traitement : 2.345 secondes
  Debit : 432.56 Mo/s
  Acceleration : 7.82x
  Efficacite : 97.8%
========================================
```

## Cas d'usage

- **Veille économique :** scraper des sites d'actualité pour les tendances
- **SEO/Marketing :** analyser les stratégies de contenu concurrentes
- **Recherche académique :** constituer un corpus pour le NLP
- **Surveillance :** détecter des changements de prix ou de contenu

## Extensions possibles

### Processeur C++
- **Support GPU CUDA :** accélération du comptage de mots
- **Indexation inversée :** moteur de recherche miniature
- **Embeddings :** vecteurs TF-IDF pour le clustering
- **Pipeline streaming :** traitement temps réel via inotify
- **Support MPI :** distribution sur datacenter

### Robot d'exploration Python
- **Sélecteurs CSS avancés :** extraction plus précise
- **Rendu JavaScript :** support Selenium/Playwright
- **Déduplication :** MinHash pour la similarité
- **Base de données :** stockage MongoDB/PostgreSQL

## Dépannage

### Robot d'exploration
- **Erreurs 429 :** réduire `--max-per-domain`
- **Timeouts :** augmenter `--timeout`
- **Mémoire :** réduire `--max-concurrent`

### Processeur C++
- **simdjson introuvable :** vérifier CMakeLists.txt et la compilation
- **OpenMP désactivé :** compiler avec `-fopenmp` (GCC/Clang) ou `/openmp` (MSVC)
- **Performance faible :** vérifier les flags `-O3 -march=native`

## Dépendances

### Python
- aiohttp >= 3.9.0
- aiofiles >= 23.2.0
- lxml >= 5.0.0
- fake-useragent >= 1.4.0
- curl-cffi >= 0.7.0 (optionnel, pour `--use-curl-cffi`)
- uvloop >= 0.19.0 (optionnel, Linux/macOS uniquement)

### C++
- simdjson >= 3.6.0
- OpenMP (intégré aux compilateurs modernes)
- C++17 ou supérieur

## Auteur

**Younouss WATT** — Étudiant en ingénierie IA

Pipeline conçu pour le traitement massif de données web avec des performances maximales.

## Licence

Ce projet est fourni à des fins éducatives et de recherche.

---

## Améliorations

Cette version garde le fonctionnement d'origine : mêmes commandes, mêmes options, mêmes valeurs par défaut, mêmes fichiers de sortie (`scraped_data.jsonl`, `visited.txt`). Les ajouts sont à côté du code existant.

### Accents

Trois endroits cassaient les accents :

- **Collecte.** Quand le serveur n'indique pas l'encodage dans l'en-tête HTTP, `aiohttp` lisait la page en UTF-8. Une page en ISO-8859-1 ou Windows-1252 donnait alors « r�seau ». Le collecteur lit maintenant l'encodage comme un navigateur : en-tête HTTP, puis `<meta charset>` de la page, puis UTF-8, puis Windows-1252. Même chose avec `--use-curl-cffi`.
- **Traitement C++.** Les mots étaient découpés en ASCII seulement : « réseau » devenait « seau » et « données » « donn ». Les lettres accentuées font maintenant partie des mots, les majuscules accentuées passent en minuscules (« École » et « école » comptent pour un seul mot), et un mot compte ses lettres, pas ses octets (« où » n'est pas compté).
- **Console Windows.** Le programme C++ affiche maintenant l'UTF-8 correctement sous Windows (plus de « Ã© »).

### Corrections de bugs

- Le processeur C++ ne compilait pas avec simdjson 3.6.0 (`std::string` remplacé par `std::string_view`).
- L'écriture sur disque s'arrêtait après une pause de plus de 0,5 s : la file n'était plus vidée et les pages étaient perdues.
- Une page XHTML commençant par `<?xml ... ?>` faisait échouer l'analyse.
- Un `<p>` contenant un lien comptait pour plusieurs paragraphes.
- Les fichiers qui ne sont pas du HTML (PDF sans extension, images) sont ignorés.
- `robots.txt` est lu avec le même schéma que la page (http ou https).
- `--allowed-domains` accepte `www.` et les sous-domaines (`example.com` autorise `www.example.com`).
- Un message explique pourquoi rien n'est collecté quand les liens de départ sont déjà dans `visited.txt`.
- Sous MSVC : boucle OpenMP avec un indice signé et `#warning` retiré.

### Lanceur automatique

Le lanceur enchaîne la collecte puis le traitement sans compiler quoi que ce soit.

- **Windows :** double-clic sur `lancer.bat`.
- **Linux / macOS :** `bash lancer.sh`.

Au premier lancement, il crée un environnement Python et installe `collecteur/requirements.txt`. Il demande ensuite le lien et les réglages (profondeur, nombre de pages, etc.), lance la collecte, puis le traitement. Les résultats vont dans `resultats/<site>_<date>/` : `donnees.jsonl`, `rapport.json` et `top_mots.csv` (s'ouvre dans Excel).

Sans questions :

```bash
python pipeline.py https://exemple.com -y --max-pages 300 --profondeur 2
```

Le lanceur reste sur le site donné (il passe `--allowed-domains` au collecteur) sauf si vous choisissez `--tous-domaines`. Il respecte `robots.txt` par défaut.

Le traitement par défaut est `processeur/traitement.py`, en Python pur : mêmes comptes que le C++, sans compilation. Le C++ reste disponible avec `--moteur cpp` une fois compilé comme indiqué plus haut.

Fichiers ajoutés : `pipeline.py`, `lancer.bat`, `lancer.sh`, `processeur/traitement.py` et `.gitignore`.
