/* partie2.c - Exclusion mutuelle : mutex global puis mutex par trajet
 *
 * Usage : ./partie2 global   ou   ./partie2 trajet
 * Compilation : gcc partie2.c -o partie2 -pthread
 */
#include "commun.h"

#define NB_AGENCES   3
#define NB_GUICHETS  4
#define DEMANDES     16
#define TRAITEMENT   2000        /* usleep dans la section critique (us) */

static int             mode_global = 0;
static pthread_mutex_t verrouGlobal = PTHREAD_MUTEX_INITIALIZER;
static int             reussites[NB_AGENCES * NB_GUICHETS];

int reserver(int trajet, int client)
{
    Trajet *T = &base.trajets[trajet];
    int p = -1;

    /* On verrouille AVANT la recherche : sinon deux threads peuvent trouver
     * la meme place libre (le test et l'affectation forment un tout). */
    if (mode_global) pthread_mutex_lock(&verrouGlobal);
    else             pthread_mutex_lock(&T->verrou);

    for (int i = 0; i < NB_PLACES; i++) {
        if (T->places[i] == 0) { p = i; break; }
    }
    if (p != -1) {
        usleep(TRAITEMENT);
        T->places[p] = client;
    }

    if (mode_global) pthread_mutex_unlock(&verrouGlobal);
    else             pthread_mutex_unlock(&T->verrou);

    /* Le compteur est protege a part : il est partage entre TOUS les trajets,
     * donc le verrou du trajet ne suffit pas. Section critique minuscule. */
    if (p != -1) {
        pthread_mutex_lock(&base.verrouCompteurs);
        base.billetsVendus++;
        pthread_mutex_unlock(&base.verrouCompteurs);
    }
    return p;
}

void *guichet(void *a)
{
    int id = *(int *)a;
    unsigned int graine = 4321 + id * 91 + (unsigned)time(NULL);

    for (int k = 0; k < DEMANDES; k++) {
        int trajet = rand_r(&graine) % NB_TRAJETS;
        int client = id * 1000 + k + 1;
        if (reserver(trajet, client) >= 0)
            reussites[id]++;
    }
    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc < 2) {
        fprintf(stderr, "usage : %s global|trajet\n", argv[0]);
        return 1;
    }
    mode_global = (strcmp(argv[1], "global") == 0);

    pthread_t th[NB_AGENCES * NB_GUICHETS];
    int       ids[NB_AGENCES * NB_GUICHETS];

    init_base();
    double debut = now_ms();

    for (int i = 0; i < NB_AGENCES * NB_GUICHETS; i++) {
        ids[i] = i;
        pthread_create(&th[i], NULL, guichet, &ids[i]);
    }
    for (int i = 0; i < NB_AGENCES * NB_GUICHETS; i++)
        pthread_join(th[i], NULL);

    double duree = now_ms() - debut;

    int total_ok = 0;
    for (int i = 0; i < NB_AGENCES * NB_GUICHETS; i++)
        total_ok += reussites[i];
    int occupees = compter_occupees();

    printf("%-6s | temps = %7.1f ms | vendus = %3d | reussites = %3d | occupees = %3d | doubles = %d | %s\n",
           mode_global ? "global" : "trajet", duree,
           base.billetsVendus, total_ok, occupees, total_ok - occupees,
           (base.billetsVendus == occupees && total_ok == occupees) ? "OK" : "ERREUR");

    detruire_base();
    return 0;
}
