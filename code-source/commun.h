/* commun.h - structures et petites fonctions utilitaires
 * partagees par les parties 1, 2, 3 et 5.
 * (projet.c, le scenario final, a ses propres structures.)
 */
#ifndef COMMUN_H
#define COMMUN_H

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <time.h>

#define NB_TRAJETS 5
#define NB_PLACES  40

static const char *NOMS[NB_TRAJETS] = {
    "Alger-Bejaia", "Bejaia-Setif", "Setif-Alger",
    "Alger-Constantine", "Constantine-Bejaia"
};

/* Un trajet : 40 places, 0 = libre sinon identifiant du client */
typedef struct {
    char            nom[32];
    int             places[NB_PLACES];
    pthread_mutex_t verrou;          /* utilise a partir de la partie 2 */
} Trajet;

/* La base de reservations (variable globale partagee) */
typedef struct {
    Trajet          trajets[NB_TRAJETS];
    int             billetsVendus;
    int             annulations;
    pthread_mutex_t verrouCompteurs;  /* protege billetsVendus / annulations */
} BaseReservations;

static BaseReservations base;

static inline void init_base(void)
{
    memset(&base, 0, sizeof(base));
    for (int t = 0; t < NB_TRAJETS; t++) {
        strncpy(base.trajets[t].nom, NOMS[t], sizeof(base.trajets[t].nom) - 1);
        pthread_mutex_init(&base.trajets[t].verrou, NULL);
    }
    pthread_mutex_init(&base.verrouCompteurs, NULL);
}

static inline void detruire_base(void)
{
    for (int t = 0; t < NB_TRAJETS; t++)
        pthread_mutex_destroy(&base.trajets[t].verrou);
    pthread_mutex_destroy(&base.verrouCompteurs);
}

/* nombre de places non nulles dans toute la base */
static inline int compter_occupees(void)
{
    int n = 0;
    for (int t = 0; t < NB_TRAJETS; t++)
        for (int p = 0; p < NB_PLACES; p++)
            if (base.trajets[t].places[p] != 0) n++;
    return n;
}

/* temps courant en millisecondes (horloge monotone) */
static inline double now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}

#endif
