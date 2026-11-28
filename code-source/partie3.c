/* partie3.c - Lecteurs / redacteurs
 *
 * Usage : ./partie3 prio_lecteurs | equitable | rwlock | rwlock_redacteur
 * Compilation : gcc partie3.c -o partie3 -pthread
 *
 * Les consultations (lecteurs) lisent le nombre de places libres d'un trajet.
 * Les reservations (redacteurs) modifient la base. Ici un seul verrou
 * lecteurs/redacteurs protege toute la base, pour bien isoler le probleme.
 */
#include "commun.h"
#include <semaphore.h>

#define NB_LECTEURS      8
#define NB_REDACTEURS    3
#define CONSULT_PAR_LECT 300      /* consultations par thread lecteur */
#define RESERV_PAR_RED   10       /* reservations par thread redacteur */
#define US_LECTURE       1000
#define US_ECRITURE      2000

enum { PRIO_LECTEURS, EQUITABLE, RWLOCK, RWLOCK_RED };
static int mode;

/* --- primitives du schema lecteurs-redacteurs --- */
static int             nbLecteurs = 0;
static pthread_mutex_t mutexLecteurs = PTHREAD_MUTEX_INITIALIZER;  /* protege nbLecteurs */
static sem_t           semRedacteur;      /* "la base est libre" : 1 redacteur OU le groupe de lecteurs */
static sem_t           tourniquet;        /* variante equitable */
static pthread_rwlock_t rw;

static void debut_lecture(void)
{
    if (mode == RWLOCK || mode == RWLOCK_RED) { pthread_rwlock_rdlock(&rw); return; }

    if (mode == EQUITABLE) {               /* un redacteur en attente bloque les nouveaux lecteurs */
        sem_wait(&tourniquet);
        sem_post(&tourniquet);
    }
    pthread_mutex_lock(&mutexLecteurs);
    nbLecteurs++;
    if (nbLecteurs == 1)                   /* le premier lecteur ferme la porte aux redacteurs */
        sem_wait(&semRedacteur);
    pthread_mutex_unlock(&mutexLecteurs);
}

static void fin_lecture(void)
{
    if (mode == RWLOCK || mode == RWLOCK_RED) { pthread_rwlock_unlock(&rw); return; }

    pthread_mutex_lock(&mutexLecteurs);
    nbLecteurs--;
    if (nbLecteurs == 0)                   /* le dernier lecteur la rouvre */
        sem_post(&semRedacteur);
    pthread_mutex_unlock(&mutexLecteurs);
}

static void debut_ecriture(void)
{
    if (mode == RWLOCK || mode == RWLOCK_RED) { pthread_rwlock_wrlock(&rw); return; }

    if (mode == EQUITABLE)
        sem_wait(&tourniquet);             /* on bloque les lecteurs qui arrivent apres nous */
    sem_wait(&semRedacteur);
}

static void fin_ecriture(void)
{
    if (mode == RWLOCK || mode == RWLOCK_RED) { pthread_rwlock_unlock(&rw); return; }

    sem_post(&semRedacteur);
    if (mode == EQUITABLE)
        sem_post(&tourniquet);
}

/* --- travail des threads --- */
static double attente_tot[NB_REDACTEURS];
static double attente_max[NB_REDACTEURS];
static int    nb_consult_faites[NB_LECTEURS];
static int    nb_ok[NB_REDACTEURS];

static int consulter(int trajet)
{
    int libres = 0;
    for (int p = 0; p < NB_PLACES; p++)
        if (base.trajets[trajet].places[p] == 0) libres++;
    usleep(US_LECTURE);
    return libres;
}

static void *lecteur(void *a)
{
    int id = *(int *)a;
    unsigned int graine = 100 + id;
    for (int k = 0; k < CONSULT_PAR_LECT; k++) {
        debut_lecture();
        (void)consulter(rand_r(&graine) % NB_TRAJETS);
        fin_lecture();
        nb_consult_faites[id]++;
    }
    return NULL;
}

static void *redacteur(void *a)
{
    int id = *(int *)a;
    unsigned int graine = 900 + id;
    usleep(5000);                         /* les lecteurs demarrent en premier */

    for (int k = 0; k < RESERV_PAR_RED; k++) {
        int t = rand_r(&graine) % NB_TRAJETS;
        double avant = now_ms();
        debut_ecriture();
        double attente = now_ms() - avant;

        int p = -1;
        for (int i = 0; i < NB_PLACES; i++)
            if (base.trajets[t].places[i] == 0) { p = i; break; }
        if (p != -1) {
            usleep(US_ECRITURE);
            base.trajets[t].places[p] = (id + 1) * 1000 + k + 1;
            base.billetsVendus++;         /* protege : on est seul dans la base */
            nb_ok[id]++;
        }
        fin_ecriture();

        attente_tot[id] += attente;
        if (attente > attente_max[id]) attente_max[id] = attente;
        usleep(1000);
    }
    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc < 2) {
        fprintf(stderr, "usage : %s prio_lecteurs|equitable|rwlock|rwlock_redacteur\n", argv[0]);
        return 1;
    }
    if      (!strcmp(argv[1], "prio_lecteurs"))    mode = PRIO_LECTEURS;
    else if (!strcmp(argv[1], "equitable"))        mode = EQUITABLE;
    else if (!strcmp(argv[1], "rwlock"))           mode = RWLOCK;
    else if (!strcmp(argv[1], "rwlock_redacteur")) mode = RWLOCK_RED;
    else { fprintf(stderr, "mode inconnu\n"); return 1; }

    init_base();
    sem_init(&semRedacteur, 0, 1);
    sem_init(&tourniquet, 0, 1);

    pthread_rwlockattr_t attr;
    pthread_rwlockattr_init(&attr);
    if (mode == RWLOCK_RED)
        pthread_rwlockattr_setkind_np(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
    pthread_rwlock_init(&rw, &attr);
    pthread_rwlockattr_destroy(&attr);

    pthread_t tl[NB_LECTEURS], tr[NB_REDACTEURS];
    int idl[NB_LECTEURS], idr[NB_REDACTEURS];

    double debut = now_ms();
    for (int i = 0; i < NB_LECTEURS; i++)   { idl[i] = i; pthread_create(&tl[i], NULL, lecteur, &idl[i]); }
    for (int i = 0; i < NB_REDACTEURS; i++) { idr[i] = i; pthread_create(&tr[i], NULL, redacteur, &idr[i]); }
    for (int i = 0; i < NB_REDACTEURS; i++) pthread_join(tr[i], NULL);
    double fin_red = now_ms() - debut;
    for (int i = 0; i < NB_LECTEURS; i++)   pthread_join(tl[i], NULL);
    double duree = now_ms() - debut;

    double somme = 0, maxi = 0;
    int ok = 0;
    for (int i = 0; i < NB_REDACTEURS; i++) {
        somme += attente_tot[i];
        if (attente_max[i] > maxi) maxi = attente_max[i];
        ok += nb_ok[i];
    }
    int nb_reserv = NB_REDACTEURS * RESERV_PAR_RED;

    printf("%-17s | attente moy. reservation = %8.1f ms | max = %8.1f ms | "
           "fin des redacteurs = %7.1f ms | total = %7.1f ms | coherence : %s\n",
           argv[1], somme / nb_reserv, maxi, fin_red, duree,
           (ok == base.billetsVendus && ok == compter_occupees()) ? "OK" : "ERREUR");

    sem_destroy(&semRedacteur);
    sem_destroy(&tourniquet);
    pthread_rwlock_destroy(&rw);
    detruire_base();
    return 0;
}
