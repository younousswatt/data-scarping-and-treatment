/**
 * Processeur JSONL parallele
 * Processeur C++17 haute performance pour les donnees JSON Lines
 * utilisant simdjson et OpenMP
 *
 * Fonctionnalites :
 * - Chargement zero-copie par memoire mappee (mmap) avec repli std::string
 * - Parsing JSON accelifere par SIMD via simdjson
 * - Traitement parallele OpenMP avec blocs contigus alignes sur les lignes
 * - Structures thread-local sans verrou pendant le traitement
 * - Analyse de frequence de mots ASCII avec extraction top-N
 * - Metriques de performance et calcul du speedup
 */

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#ifdef _OPENMP
#include <omp.h>
#else
// OpenMP absent : execution sur un seul thread (#warning retire, MSVC ne le connait pas)
static int omp_get_thread_num() { return 0; }
static int omp_get_max_threads() { return 1; }
#endif

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "simdjson.h"

namespace fs = std::filesystem;

// ---------------------------------------------------------------------------
// Entree fichier memoire mappee (zero-copie) avec repli std::string
// ---------------------------------------------------------------------------

class FichierMappe {
public:
    FichierMappe() = default;
    FichierMappe(const FichierMappe&) = delete;
    FichierMappe& operator=(const FichierMappe&) = delete;

    ~FichierMappe() { fermer(); }

    bool ouvrir(const std::string& chemin, size_t& taille_sortie) {
        fermer();
#ifdef _WIN32
        handle_fichier_ = CreateFileA(chemin.c_str(), GENERIC_READ,
                                      FILE_SHARE_READ | FILE_SHARE_WRITE,
                                      nullptr, OPEN_EXISTING,
                                      FILE_ATTRIBUTE_NORMAL, nullptr);
        if (handle_fichier_ == INVALID_HANDLE_VALUE) {
            return false;
        }
        LARGE_INTEGER taille_fichier{};
        if (!GetFileSizeEx(handle_fichier_, &taille_fichier)) {
            fermer();
            return false;
        }
        if (taille_fichier.QuadPart == 0) {
            fermer();
            taille_sortie = 0;
            return true;  // fichier vide : rien a mapper
        }
        handle_mapping_ = CreateFileMappingA(handle_fichier_, nullptr, PAGE_READONLY,
                                             0, 0, nullptr);
        if (handle_mapping_ == nullptr) {
            fermer();
            return false;
        }
        donnees_ = static_cast<const char*>(
            MapViewOfFile(handle_mapping_, FILE_MAP_READ, 0, 0, 0));
        if (donnees_ == nullptr) {
            fermer();
            return false;
        }
        taille_ = static_cast<size_t>(taille_fichier.QuadPart);
#else
        fd_ = ::open(chemin.c_str(), O_RDONLY);
        if (fd_ < 0) {
            return false;
        }
        struct stat st;
        if (fstat(fd_, &st) != 0) {
            fermer();
            return false;
        }
        taille_ = static_cast<size_t>(st.st_size);
        if (taille_ == 0) {
            taille_sortie = 0;
            return true;  // fichier vide : rien a mapper
        }
        void* zone_mappee = mmap(nullptr, taille_, PROT_READ, MAP_PRIVATE, fd_, 0);
        if (zone_mappee == MAP_FAILED) {
            fermer();
            return false;
        }
        donnees_ = static_cast<const char*>(zone_mappee);
#endif
        taille_sortie = taille_;
        return true;
    }

    void fermer() {
#ifdef _WIN32
        if (donnees_ != nullptr) {
            UnmapViewOfFile(const_cast<char*>(donnees_));
            donnees_ = nullptr;
        }
        if (handle_mapping_ != nullptr) {
            CloseHandle(handle_mapping_);
            handle_mapping_ = nullptr;
        }
        if (handle_fichier_ != INVALID_HANDLE_VALUE) {
            CloseHandle(handle_fichier_);
            handle_fichier_ = INVALID_HANDLE_VALUE;
        }
#else
        if (donnees_ != nullptr) {
            munmap(const_cast<char*>(donnees_), taille_);
            donnees_ = nullptr;
        }
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
#endif
        taille_ = 0;
    }

    const char* donnees() const { return donnees_; }
    size_t taille() const { return taille_; }

private:
    const char* donnees_ = nullptr;
    size_t taille_ = 0;
#ifdef _WIN32
    HANDLE handle_fichier_ = INVALID_HANDLE_VALUE;
    HANDLE handle_mapping_ = nullptr;
#else
    int fd_ = -1;
#endif
};

struct DonneesEntree {
    FichierMappe fichier_mappe;
    std::string repli;  // utilise seulement si mmap est indisponible
    bool utilise_mmap = false;

    const char* donnees() const {
        if (utilise_mmap) {
            return fichier_mappe.donnees();
        }
        return repli.data();  // pointeur valide meme vide (C++17)
    }

    size_t taille() const {
        return utilise_mmap ? fichier_mappe.taille() : repli.size();
    }
};

bool charger_entree(const std::string& nom_fichier, DonneesEntree& entree) {
    size_t taille_mmap = 0;
    if (entree.fichier_mappe.ouvrir(nom_fichier, taille_mmap)) {
        entree.utilise_mmap = (taille_mmap > 0);
        return true;
    }
    // Repli : lecture complete du fichier en memoire
    std::ifstream flux(nom_fichier, std::ios::binary);
    if (!flux) {
        return false;
    }
    entree.repli.assign(std::istreambuf_iterator<char>(flux),
                        std::istreambuf_iterator<char>());
    entree.utilise_mmap = false;
    return true;
}

// ---------------------------------------------------------------------------
// Structures de statistiques
// ---------------------------------------------------------------------------

struct StatsLocales {
    size_t pages_traitees = 0;
    size_t paragraphes_traitees = 0;
    size_t mots_traitees = 0;
    size_t lignes_malformees = 0;
    std::unordered_map<std::string, size_t> frequence_mots;

    void fusionner(const StatsLocales& autre) {
        pages_traitees += autre.pages_traitees;
        paragraphes_traitees += autre.paragraphes_traitees;
        mots_traitees += autre.mots_traitees;
        lignes_malformees += autre.lignes_malformees;
        for (const auto& [mot, compte] : autre.frequence_mots) {
            frequence_mots[mot] += compte;
        }
    }
};

struct StatsGlobales {
    size_t pages_totales = 0;
    size_t paragraphes_totaux = 0;
    size_t mots_totaux = 0;
    size_t mots_uniques = 0;
    size_t lignes_malformees = 0;
    std::vector<std::pair<std::string, size_t>> mots_plus_frequents;
    double temps_traitement_secondes = 0.0;
    double debit_mo_par_sec = 0.0;
    double acceleration = 0.0;
};

struct BlocFichier {
    size_t debut_offset;
    size_t fin_offset;
};

// ---------------------------------------------------------------------------
// Extraction de mots (UTF-8, faible allocation)
// ---------------------------------------------------------------------------

inline bool est_caractere_mot(unsigned char c) {
    // CORRECTION : les octets >= 0x80 (lettres accentuees UTF-8) font partie
    // du mot. Avant, "donnees" accentue devenait "donn" et "reseau" "seau".
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80;
}

// Longueur d'un separateur UTF-8 courant a la position i (0 si aucun) :
// espace insecable, guillemets << >>, apostrophes et tirets typographiques.
inline size_t longueur_separateur_utf8(const char* t, size_t i, size_t n) {
    const auto o = [&](size_t k) { return static_cast<unsigned char>(t[k]); };
    if (i + 1 < n && o(i) == 0xC2 && (o(i + 1) == 0xA0 || o(i + 1) == 0xAB || o(i + 1) == 0xBB)) {
        return 2;
    }
    if (i + 2 < n && o(i) == 0xE2 && o(i + 1) == 0x80) {
        return 3;  // bloc U+2000-U+203F : ponctuation generale
    }
    return 0;
}

void extraire_mots(const char* texte, size_t longueur,
                   std::unordered_map<std::string, size_t>& frequence_mots,
                   size_t& compteur_mots) {
    thread_local std::string mot;
    mot.clear();
    size_t nb_lettres = 0;  // lettres, pas octets : "ou" accentue fait 3 octets mais 2 lettres

    auto vider = [&]() {
        if (nb_lettres >= 3) {
            frequence_mots[mot]++;
            ++compteur_mots;
        }
        mot.clear();
        nb_lettres = 0;
    };

    for (size_t i = 0; i < longueur; ++i) {
        unsigned char c = static_cast<unsigned char>(texte[i]);
        const size_t sep = longueur_separateur_utf8(texte, i, longueur);
        if (sep > 0) {
            vider();
            i += sep - 1;
        } else if (est_caractere_mot(c)) {
            if (c < 0x80) {
                mot += static_cast<char>(c | 0x20);  // minuscule ASCII
            } else if (c == 0xC3 && i + 1 < longueur) {
                // CORRECTION ACCENTS : majuscules accentuees (A grave .. Thorn, sauf
                // le signe multiplie C3 97) passees en minuscules, comme en Python :
                // "Ecole" avec E accent aigu et "ecole" accentue comptent pour un seul mot.
                unsigned char suivant = static_cast<unsigned char>(texte[i + 1]);
                if (suivant >= 0x80 && suivant <= 0x9E && suivant != 0x97) {
                    suivant = static_cast<unsigned char>(suivant + 0x20);
                }
                mot += static_cast<char>(c);
                mot += static_cast<char>(suivant);
                ++i;
            } else if (c == 0xC5 && i + 1 < longueur &&
                       static_cast<unsigned char>(texte[i + 1]) == 0x92) {
                mot += "\xC5\x93";  // OE lie majuscule -> minuscule (Oeuvre)
                ++i;
            } else {
                mot += static_cast<char>(c);
            }
            if (c < 0x80 || c >= 0xC0) {
                ++nb_lettres;  // un octet de tete UTF-8 = une nouvelle lettre
            }
        } else {
            vider();
        }
    }
    vider();
}

// ---------------------------------------------------------------------------
// Decoupage en blocs : contigus, alignes sur les lignes, sans chevauchement
// ---------------------------------------------------------------------------

size_t trouver_prochain_saut_ligne(const char* donnees, size_t offset, size_t taille_fichier) {
    for (size_t i = offset; i < taille_fichier; ++i) {
        if (donnees[i] == '\n') {
            return i;
        }
    }
    return taille_fichier;
}

std::vector<BlocFichier> creer_blocs_fichier(const char* donnees, size_t taille_fichier,
                                             int nb_threads) {
    std::vector<BlocFichier> blocs;
    if (nb_threads <= 1 || taille_fichier == 0) {
        blocs.push_back({0, taille_fichier});
        return blocs;
    }

    blocs.reserve(static_cast<size_t>(nb_threads));
    size_t fin_precedente = 0;
    for (int i = 0; i < nb_threads; ++i) {
        BlocFichier bloc;
        bloc.debut_offset = fin_precedente;
        if (i == nb_threads - 1) {
            bloc.fin_offset = taille_fichier;
        } else {
            // Frontiere juste apres le saut de ligne terminant la ligne qui
            // contient le point de coupure nominal -> le bloc suivant commence
            // sur une frontiere de ligne : aucune ligne traitee deux fois.
            size_t nominal = static_cast<size_t>(
                static_cast<long double>(i + 1) * taille_fichier / nb_threads);
            if (nominal <= fin_precedente) {
                nominal = fin_precedente + 1;
            }
            size_t saut = trouver_prochain_saut_ligne(donnees, nominal, taille_fichier);
            bloc.fin_offset = (saut < taille_fichier) ? saut + 1 : taille_fichier;
            if (bloc.fin_offset < bloc.debut_offset) {
                bloc.fin_offset = bloc.debut_offset;
            }
        }
        blocs.push_back(bloc);
        fin_precedente = bloc.fin_offset;
    }
    return blocs;
}

// ---------------------------------------------------------------------------
// Traitement JSON par ligne
// ---------------------------------------------------------------------------

bool traiter_ligne_json(const std::string& ligne, simdjson::dom::parser& parseur,
                        StatsLocales& statistiques) {
    if (ligne.empty() || ligne[0] != '{') {
        ++statistiques.lignes_malformees;
        return false;
    }

    try {
        simdjson::dom::element doc = parseur.parse(ligne);

        statistiques.pages_traitees++;

        std::string_view titre;  // CORRECTION : std::string ne compile pas avec simdjson::dom
        if (doc["titre"].get(titre) == simdjson::SUCCESS) {
            extraire_mots(titre.data(), titre.size(),
                          statistiques.frequence_mots, statistiques.mots_traitees);
        }

        if (doc["paragraphes"].error() == simdjson::SUCCESS &&
            doc["paragraphes"].is_array()) {
            for (auto paragraphe : doc["paragraphes"].get_array()) {
                std::string_view texte;
                if (paragraphe.get(texte) == simdjson::SUCCESS) {
                    extraire_mots(texte.data(), texte.size(),
                                  statistiques.frequence_mots, statistiques.mots_traitees);
                    statistiques.paragraphes_traitees++;
                }
            }
        }

        return true;

    } catch (const simdjson::simdjson_error&) {
        ++statistiques.lignes_malformees;
        return false;
    } catch (...) {
        ++statistiques.lignes_malformees;
        return false;
    }
}

void traiter_bloc_fichier(const char* donnees, const BlocFichier& bloc,
                          StatsLocales& statistiques) {
    simdjson::dom::parser parseur;
    std::string ligne;
    ligne.reserve(8192);

    size_t debut_ligne = bloc.debut_offset;
    for (size_t i = bloc.debut_offset; i < bloc.fin_offset; ++i) {
        if (donnees[i] == '\n') {
            ligne.assign(donnees + debut_ligne, i - debut_ligne);
            traiter_ligne_json(ligne, parseur, statistiques);
            debut_ligne = i + 1;
        }
    }
    if (debut_ligne < bloc.fin_offset) {
        ligne.assign(donnees + debut_ligne, bloc.fin_offset - debut_ligne);
        traiter_ligne_json(ligne, parseur, statistiques);
    }
}

// ---------------------------------------------------------------------------
// Extraction top-N
// ---------------------------------------------------------------------------

std::vector<std::pair<std::string, size_t>> obtenir_mots_top(
    const std::unordered_map<std::string, size_t>& frequence_mots, size_t n) {
    std::vector<std::pair<std::string, size_t>> mots(frequence_mots.begin(),
                                                    frequence_mots.end());
    std::sort(mots.begin(), mots.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });
    if (mots.size() > n) {
        mots.resize(n);
    }
    return mots;
}

StatsGlobales finaliser_stats(StatsLocales& local, double secondes_ecoulees,
                              size_t taille_fichier, size_t nb_top) {
    StatsGlobales statistiques;
    statistiques.pages_totales = local.pages_traitees;
    statistiques.paragraphes_totaux = local.paragraphes_traitees;
    statistiques.mots_totaux = local.mots_traitees;
    statistiques.mots_uniques = local.frequence_mots.size();
    statistiques.lignes_malformees = local.lignes_malformees;
    statistiques.mots_plus_frequents = obtenir_mots_top(local.frequence_mots, nb_top);
    statistiques.temps_traitement_secondes = secondes_ecoulees;

    double taille_fichier_mo = taille_fichier / (1024.0 * 1024.0);
    statistiques.debit_mo_par_sec =
        secondes_ecoulees > 1e-9 ? taille_fichier_mo / secondes_ecoulees : 0.0;
    return statistiques;
}

// ---------------------------------------------------------------------------
// Baseline sequentiel et traitement parallele (partagent une seule entree)
// ---------------------------------------------------------------------------

StatsGlobales traiter_sequentiel(const DonneesEntree& entree, size_t nb_top = 10) {
    StatsLocales resultats_locaux;
    const char* donnees = entree.donnees();
    const size_t taille_fichier = entree.taille();

    auto debut_temps = std::chrono::high_resolution_clock::now();

    simdjson::dom::parser parseur;
    std::string ligne;
    ligne.reserve(8192);

    size_t debut_ligne = 0;
    for (size_t i = 0; i < taille_fichier; ++i) {
        if (donnees[i] == '\n') {
            ligne.assign(donnees + debut_ligne, i - debut_ligne);
            traiter_ligne_json(ligne, parseur, resultats_locaux);
            debut_ligne = i + 1;
        }
    }
    if (debut_ligne < taille_fichier) {
        ligne.assign(donnees + debut_ligne, taille_fichier - debut_ligne);
        traiter_ligne_json(ligne, parseur, resultats_locaux);
    }

    auto fin_temps = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> ecoule = fin_temps - debut_temps;
    return finaliser_stats(resultats_locaux, ecoule.count(), taille_fichier, nb_top);
}

StatsGlobales traiter_parallel(const DonneesEntree& entree, int nb_threads,
                               size_t nb_top = 10) {
    const char* donnees = entree.donnees();
    const size_t taille_fichier = entree.taille();

    auto debut_temps = std::chrono::high_resolution_clock::now();

    std::vector<BlocFichier> blocs = creer_blocs_fichier(donnees, taille_fichier,
                                                        nb_threads);
    std::vector<StatsLocales> resultats_par_thread(blocs.size());

    // CORRECTION : indice signe (MSVC/OpenMP 2.0 refuse size_t) et resultats
    // ranges par bloc plutot que par thread : aucun bloc ne peut etre ignore.
    const long long nb_blocs = static_cast<long long>(blocs.size());
    #pragma omp parallel for schedule(static) num_threads(nb_threads)
    for (long long i = 0; i < nb_blocs; ++i) {
        traiter_bloc_fichier(donnees, blocs[static_cast<size_t>(i)],
                             resultats_par_thread[static_cast<size_t>(i)]);
    }

    StatsLocales resultats_fusionnes;
    for (const auto& local : resultats_par_thread) {
        resultats_fusionnes.fusionner(local);
    }

    auto fin_temps = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> ecoule = fin_temps - debut_temps;
    return finaliser_stats(resultats_fusionnes, ecoule.count(), taille_fichier, nb_top);
}

// ---------------------------------------------------------------------------
// Affichage
// ---------------------------------------------------------------------------

void afficher_statistiques(const StatsGlobales& statistiques, bool parallele, int nb_threads) {
    std::cout << "\n========================================\n";
    std::cout << "Statistiques de traitement JSONL\n";
    std::cout << "========================================\n";

    if (parallele) {
        std::cout << "Mode : Parallele (OpenMP)\n";
        std::cout << "Threads : " << nb_threads << "\n";
    } else {
        std::cout << "Mode : Sequentiel (reference)\n";
    }

    std::cout << "----------------------------------------\n";
    std::cout << "Statistiques de contenu :\n";
    std::cout << "  Pages traitees au total : " << statistiques.pages_totales << "\n";
    std::cout << "  Paragraphes au total : " << statistiques.paragraphes_totaux << "\n";
    std::cout << "  Mots au total : " << statistiques.mots_totaux << "\n";
    std::cout << "  Mots uniques : " << statistiques.mots_uniques << "\n";
    if (statistiques.lignes_malformees > 0) {
        std::cout << "  Lignes malformees/ignorees : " << statistiques.lignes_malformees << "\n";
    }

    std::cout << "----------------------------------------\n";
    std::cout << "Top " << statistiques.mots_plus_frequents.size() << " des mots les plus frequents :\n";
    for (size_t i = 0; i < statistiques.mots_plus_frequents.size(); ++i) {
        const auto& [mot, compte] = statistiques.mots_plus_frequents[i];
        std::cout << "  " << (i + 1) << ". \"" << mot << "\" : " << compte << "\n";
    }

    std::cout << "----------------------------------------\n";
    std::cout << "Metriques de performance :\n";
    std::cout << "  Temps de traitement : " << std::fixed << std::setprecision(3)
              << statistiques.temps_traitement_secondes << " secondes\n";
    std::cout << "  Debit : " << std::fixed << std::setprecision(2)
              << statistiques.debit_mo_par_sec << " Mo/s\n";

    if (statistiques.acceleration > 0) {
        std::cout << "  Acceleration : " << std::fixed << std::setprecision(2)
                  << statistiques.acceleration << "x\n";
        std::cout << "  Efficacite : " << std::fixed << std::setprecision(1)
                  << (statistiques.acceleration / nb_threads * 100.0) << "%\n";
    }

    std::cout << "========================================\n\n";
}

// ---------------------------------------------------------------------------
// Point d'entree
// ---------------------------------------------------------------------------

int main(int argc, char* argv[]) {
#ifdef _WIN32
    // CORRECTION ACCENTS : la console Windows affiche l'UTF-8 au lieu de "Ã©"
    SetConsoleOutputCP(CP_UTF8);
#endif
    std::string nom_fichier;
    int nb_threads = 0;
    size_t nb_top = 10;
    bool mode_sequentiel = false;
    bool aide = false;

    for (int i = 1; i < argc; ++i) {
        std::string argument = argv[i];

        if (argument == "-h" || argument == "--help") {
            aide = true;
        } else if (argument == "-t" || argument == "--threads") {
            if (i + 1 < argc) {
                nb_threads = std::atoi(argv[++i]);
            }
        } else if (argument == "-n" || argument == "--top") {
            if (i + 1 < argc) {
                nb_top = static_cast<size_t>(std::max(0, std::atoi(argv[++i])));
            }
        } else if (argument == "-s" || argument == "--sequential") {
            mode_sequentiel = true;
        } else if (!argument.empty() && argument[0] != '-') {
            nom_fichier = argument;
        }
    }

    if (aide || nom_fichier.empty()) {
        std::cout << "Usage : " << argv[0] << " <fichier_jsonl> [options]\n";
        std::cout << "Options :\n";
        std::cout << "  -t, --threads <n>    Nombre de threads (defaut : tous les coeurs)\n";
        std::cout << "  -n, --top <n>        Nombre de mots frequents affiches (defaut : 10)\n";
        std::cout << "  -s, --sequential     Executer uniquement la reference sequentielle\n";
        std::cout << "  -h, --help           Afficher cette aide\n";
        std::cout << "\nExemple :\n";
        std::cout << "  " << argv[0] << " scraped_data.jsonl -t 8\n";
        return 0;
    }

    if (!fs::exists(nom_fichier)) {
        std::cerr << "Erreur : fichier '" << nom_fichier << "' introuvable.\n";
        return 1;
    }

    if (nb_threads <= 0) {
        #ifdef _OPENMP
        nb_threads = omp_get_max_threads();
        #else
        nb_threads = 1;
        #endif
    }

    // Chargement unique de l'entree (mmap si possible), partage entre les runs
    DonneesEntree entree;
    if (!charger_entree(nom_fichier, entree)) {
        std::cerr << "Erreur : impossible de lire le fichier '" << nom_fichier << "'.\n";
        return 1;
    }

    std::cout << "Processeur JSONL parallele\n";
    std::cout << "==========================\n";
    std::cout << "Fichier d'entree : " << nom_fichier << "\n";
    std::cout << "Taille : " << std::fixed << std::setprecision(2)
              << (entree.taille() / (1024.0 * 1024.0)) << " Mo\n";
    std::cout << "Chargement : " << (entree.utilise_mmap ? "memoire mappee (zero-copie)" : "en memoire") << "\n";
    std::cout << "Nombre de threads : " << nb_threads << "\n\n";

    if (mode_sequentiel) {
        std::cout << "Execution de la reference sequentielle...\n";
        StatsGlobales resultats_sequentiels = traiter_sequentiel(entree, nb_top);
        afficher_statistiques(resultats_sequentiels, false, 1);
        return 0;
    }

    std::cout << "Execution du traitement parallele...\n";
    StatsGlobales resultats_parallels = traiter_parallel(entree, nb_threads, nb_top);

    std::cout << "Execution de la reference sequentielle pour comparaison...\n";
    StatsGlobales resultats_sequentiels = traiter_sequentiel(entree, nb_top);

    if (resultats_sequentiels.temps_traitement_secondes > 0 &&
        resultats_parallels.temps_traitement_secondes > 0) {
        resultats_parallels.acceleration = resultats_sequentiels.temps_traitement_secondes /
                                       resultats_parallels.temps_traitement_secondes;
    }

    afficher_statistiques(resultats_parallels, true, nb_threads);
    std::cout << "Reference sequentielle pour comparaison :\n";
    afficher_statistiques(resultats_sequentiels, false, 1);

    return 0;
}
