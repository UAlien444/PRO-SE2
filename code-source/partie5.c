/* partie5.c - Billets aller-retour : interblocage et solutions
 *
 * Usage : ./partie5 deadlock | ordre | trylock | livelock
 * Compilation : gcc partie5.c -o partie5 -pthread
 *
 * Deux guichets reservent un aller-retour sur les memes trajets T1 et T2,
 * l'un dans l'ordre (T1,T2) et l'autre dans l'ordre (T2,T1).
 *
 * Remarque : en mode "deadlock", le second verrou est pris avec
 * pthread_mutex_timedlock (2 s) uniquement pour DETECTER l'interblocage et
 * pouvoir terminer le programme proprement. Avec un simple pthread_mutex_lock
 * le programme reste bloque indefiniment.
 */
#include "commun.h"
#include <errno.h>

enum { DEADLOCK, ORDRE, TRYLOCK, LIVELOCK };
static int mode;

#define PAUSE_ENTRE_VERROUS 1000      /* us, pour provoquer l'entrelacement */
#define ALLERS_RETOURS      5
#define MAX_ESSAIS_LIVELOCK 200

static int interblocages = 0;
static int abandons      = 0;
static long essais_rates = 0;
static pthread_mutex_t verrouStats = PTHREAD_MUTEX_INITIALIZER;

static int place_libre(int t)
{
    for (int p = 0; p < NB_PLACES; p++)
        if (base.trajets[t].places[p] == 0) return p;
    return -1;
}

/* retourne 0 si ok, -1 si echec (interblocage detecte ou abandon) */
int reserver_aller_retour(int t1, int t2, int client)
{
    int premier = t1, second = t2;

    if (mode == ORDRE && premier > second) {      /* ordre global : indice le plus petit d'abord */
        premier = t2;
        second  = t1;
    }

    if (mode == TRYLOCK || mode == LIVELOCK) {
        unsigned int graine = (unsigned)client * 31 + 7;
        int essais = 0;
        for (;;) {
            pthread_mutex_lock(&base.trajets[premier].verrou);
            usleep(PAUSE_ENTRE_VERROUS);
            if (pthread_mutex_trylock(&base.trajets[second].verrou) == 0)
                break;                              /* on tient les deux verrous */

            /* echec : on relache TOUT ce qu'on tient avant de reessayer */
            pthread_mutex_unlock(&base.trajets[premier].verrou);
            pthread_mutex_lock(&verrouStats);
            essais_rates++;
            pthread_mutex_unlock(&verrouStats);
            essais++;

            if (mode == LIVELOCK) {
                if (essais >= MAX_ESSAIS_LIVELOCK) {  /* on abandonne */
                    pthread_mutex_lock(&verrouStats);
                    abandons++;
                    pthread_mutex_unlock(&verrouStats);
                    return -1;
                }
                usleep(PAUSE_ENTRE_VERROUS);          /* attente FIXE : les deux restent synchrones */
            } else {
                usleep(rand_r(&graine) % 2000);       /* attente ALEATOIRE : casse la symetrie */
            }
        }
    } else {
        pthread_mutex_lock(&base.trajets[premier].verrou);
        usleep(PAUSE_ENTRE_VERROUS);

        if (mode == DEADLOCK) {
            struct timespec limite;
            clock_gettime(CLOCK_REALTIME, &limite);
            limite.tv_sec += 2;
            if (pthread_mutex_timedlock(&base.trajets[second].verrou, &limite) == ETIMEDOUT) {
                printf("  [guichet client %d] INTERBLOCAGE : je tiens T%d et j'attends T%d depuis 2 s\n",
                       client, premier + 1, second + 1);
                pthread_mutex_lock(&verrouStats);
                interblocages++;
                pthread_mutex_unlock(&verrouStats);
                pthread_mutex_unlock(&base.trajets[premier].verrou);
                return -1;
            }
        } else {
            pthread_mutex_lock(&base.trajets[second].verrou);
        }
    }

    /* --- section critique : on tient les deux trajets --- */
    int p1 = place_libre(t1);
    int p2 = place_libre(t2);
    int res = -1;
    if (p1 != -1 && p2 != -1) {
        base.trajets[t1].places[p1] = client;
        base.trajets[t2].places[p2] = client;
        pthread_mutex_lock(&base.verrouCompteurs);
        base.billetsVendus += 2;
        pthread_mutex_unlock(&base.verrouCompteurs);
        res = 0;
    }

    pthread_mutex_unlock(&base.trajets[second].verrou);
    pthread_mutex_unlock(&base.trajets[premier].verrou);
    return res;
}

static int ok_total = 0;

static void *guichet(void *a)
{
    int id = *(int *)a;
    for (int k = 0; k < ALLERS_RETOURS; k++) {
        int client = (id + 1) * 100 + k + 1;
        int r = (id == 0) ? reserver_aller_retour(0, 1, client)    /* (T1, T2) */
                          : reserver_aller_retour(1, 0, client);   /* (T2, T1) */
        if (r == 0) {
            pthread_mutex_lock(&verrouStats);
            ok_total++;
            pthread_mutex_unlock(&verrouStats);
        }
    }
    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc < 2) {
        fprintf(stderr, "usage : %s deadlock|ordre|trylock|livelock\n", argv[0]);
        return 1;
    }
    if      (!strcmp(argv[1], "deadlock")) mode = DEADLOCK;
    else if (!strcmp(argv[1], "ordre"))    mode = ORDRE;
    else if (!strcmp(argv[1], "trylock"))  mode = TRYLOCK;
    else if (!strcmp(argv[1], "livelock")) mode = LIVELOCK;
    else { fprintf(stderr, "mode inconnu\n"); return 1; }

    init_base();
    pthread_t th[2];
    int ids[2] = {0, 1};

    double debut = now_ms();
    pthread_create(&th[0], NULL, guichet, &ids[0]);
    pthread_create(&th[1], NULL, guichet, &ids[1]);
    pthread_join(th[0], NULL);
    pthread_join(th[1], NULL);
    double duree = now_ms() - debut;

    printf("%-8s | duree = %8.1f ms | A/R reussis = %2d/%d | interblocages detectes = %d | "
           "essais rates (trylock) = %ld | abandons = %d | places occupees = %d (vendus = %d)\n",
           argv[1], duree, ok_total, 2 * ALLERS_RETOURS, interblocages,
           essais_rates, abandons, compter_occupees(), base.billetsVendus);

    detruire_base();
    return 0;
}
