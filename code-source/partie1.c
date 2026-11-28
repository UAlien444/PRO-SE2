/* partie1.c - Reservation SANS aucune synchronisation
 * 3 agences x 4 guichets = 12 threads qui reservent en meme temps.
 *
 * Compilation : gcc partie1.c -o partie1 -pthread
 */
#include "commun.h"

#define NB_AGENCES   3
#define NB_GUICHETS  4
#define DEMANDES     16          /* par guichet : 12*16 = 192 < 200 places */

static int reussites[NB_AGENCES * NB_GUICHETS];   /* reservations "reussies" par thread */

/* Cherche la premiere place libre, attend un peu (traitement), puis l'affecte.
 * Retourne le numero de la place, ou -1 si le trajet est complet. */
int reserver(int trajet, int client)
{
    Trajet *T = &base.trajets[trajet];
    int p = -1;

    for (int i = 0; i < NB_PLACES; i++) {      /* (1) lecture : place libre ? */
        if (T->places[i] == 0) { p = i; break; }
    }
    if (p == -1)
        return -1;

    usleep(200);                                /* simulation du traitement */

    T->places[p] = client;                      /* (2) ecriture */
    base.billetsVendus++;                       /* (3) compteur : read-modify-write */
    return p;
}

typedef struct { int id; int agence; } Arg;

void *guichet(void *a)
{
    Arg *arg = (Arg *)a;
    unsigned int graine = 1234 + arg->id * 77 + (unsigned)time(NULL);

    for (int k = 0; k < DEMANDES; k++) {
        int trajet = rand_r(&graine) % NB_TRAJETS;
        int client = arg->id * 1000 + k + 1;     /* identifiant unique, jamais 0 */
        if (reserver(trajet, client) >= 0)
            reussites[arg->id]++;
    }
    return NULL;
}

int main(void)
{
    pthread_t th[NB_AGENCES * NB_GUICHETS];
    Arg       args[NB_AGENCES * NB_GUICHETS];

    init_base();

    for (int i = 0; i < NB_AGENCES * NB_GUICHETS; i++) {
        args[i].id = i;
        args[i].agence = i / NB_GUICHETS;
        pthread_create(&th[i], NULL, guichet, &args[i]);
    }
    for (int i = 0; i < NB_AGENCES * NB_GUICHETS; i++)
        pthread_join(th[i], NULL);

    int total_ok = 0;
    for (int i = 0; i < NB_AGENCES * NB_GUICHETS; i++)
        total_ok += reussites[i];

    int occupees = compter_occupees();
    int doubles  = total_ok - occupees;         /* places ecrasees (vendues 2 fois) */

    printf("compteur billetsVendus = %3d | reservations reussies = %3d | "
           "places occupees = %3d | places attribuees 2 fois = %3d | "
           "incrementations perdues = %3d\n",
           base.billetsVendus, total_ok, occupees, doubles,
           total_ok - base.billetsVendus);

    detruire_base();
    return 0;
}
