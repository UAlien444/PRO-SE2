/* projet.c - Systeme de reservation multi-agences : scenario complet
 *
 * 3 agences, chacune avec 1 thread reception, 4 threads guichets et un
 * tampon circulaire de 8 demandes. 1 thread journal unique ecrit journal.log.
 *
 * Compilation : gcc projet.c -o projet -pthread
 * Usage       : ./projet [--stats]      (Ctrl+C = arret propre)
 */
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <errno.h>
#include <time.h>

#define NB_AGENCES     3
#define NB_GUICHETS    4
#define NB_TRAJETS     5
#define NB_PLACES      40
#define TAILLE_TAMPON  8
#define TAILLE_LOG     32

/* scenario (totaux sur les 3 agences) */
#define TOTAL_RESERVATIONS  300
#define TOTAL_ANNULATIONS   50
#define TOTAL_CONSULTATIONS 500
#define TOTAL_ALLER_RETOUR  20

static const char *NOMS[NB_TRAJETS] = {
    "Alger-Bejaia", "Bejaia-Setif", "Setif-Alger",
    "Alger-Constantine", "Constantine-Bejaia"
};

/* ------------------------------------------------------------------ */
/*  Base de reservations                                              */
/* ------------------------------------------------------------------ */
typedef struct {
    char             nom[32];
    int              places[NB_PLACES];   /* 0 = libre, sinon id du client */
    pthread_rwlock_t verrou;              /* lecteurs-redacteurs, un par trajet */
} Trajet;

typedef struct {
    Trajet          trajets[NB_TRAJETS];
    int             billetsVendus;
    int             annulations;
    pthread_mutex_t verrouCompteurs;      /* protege les deux compteurs */
} BaseReservations;

static BaseReservations base;
static int conflits = 0;                  /* places attribuees a un 2e client (doit rester 0) */
static int opsTraitees = 0;               /* nb de demandes traitees par les guichets */
static int demandesEnvoyees = 0;          /* nb de demandes deposees par les receptions */
static pthread_mutex_t verrouStats = PTHREAD_MUTEX_INITIALIZER;  /* conflits, ops, envoyees */

static volatile sig_atomic_t arret = 0;   /* positionne par SIGINT */
static volatile int          fin_stats = 0;

/* ------------------------------------------------------------------ */
/*  Demandes et tampon circulaire d'agence (producteur / consommateurs) */
/* ------------------------------------------------------------------ */
enum { REQ_RESERVATION, REQ_ANNULATION, REQ_CONSULTATION, REQ_ALLER_RETOUR, REQ_POISON };

typedef struct {
    int type;
    int trajet;
    int trajet2;      /* seulement pour l'aller-retour */
    int client;
} Requete;

typedef struct {
    Requete         tab[TAILLE_TAMPON];
    int             tete, queue, nb;
    pthread_mutex_t mutex;
    pthread_cond_t  pasPlein;
    pthread_cond_t  pasVide;
} Tampon;

static Tampon tampons[NB_AGENCES];

static void tampon_init(Tampon *t)
{
    t->tete = t->queue = t->nb = 0;
    pthread_mutex_init(&t->mutex, NULL);
    pthread_cond_init(&t->pasPlein, NULL);
    pthread_cond_init(&t->pasVide, NULL);
}

static void deposer(Tampon *t, Requete r)
{
    pthread_mutex_lock(&t->mutex);
    while (t->nb == TAILLE_TAMPON)                 /* while : on re-teste apres chaque reveil */
        pthread_cond_wait(&t->pasPlein, &t->mutex);
    t->tab[t->queue] = r;
    t->queue = (t->queue + 1) % TAILLE_TAMPON;
    t->nb++;
    pthread_cond_signal(&t->pasVide);
    pthread_mutex_unlock(&t->mutex);
}

static Requete retirer(Tampon *t)
{
    pthread_mutex_lock(&t->mutex);
    while (t->nb == 0)
        pthread_cond_wait(&t->pasVide, &t->mutex);
    Requete r = t->tab[t->tete];
    t->tete = (t->tete + 1) % TAILLE_TAMPON;
    t->nb--;
    pthread_cond_signal(&t->pasPlein);
    pthread_mutex_unlock(&t->mutex);
    return r;
}

/* ------------------------------------------------------------------ */
/*  File de logs globale : plusieurs producteurs, un seul consommateur */
/* ------------------------------------------------------------------ */
typedef struct {
    char texte[256];
    int  fin;         /* message "poison" pour le thread journal */
} MsgLog;

static MsgLog          fileLog[TAILLE_LOG];
static int             logTete = 0, logQueue = 0;
static sem_t           semLibre;      /* nb de cases libres      (init TAILLE_LOG) */
static sem_t           semMsg;        /* nb de messages en attente (init 0)         */
static pthread_mutex_t mutexLog = PTHREAD_MUTEX_INITIALIZER;  /* entre producteurs seulement */

static void horodatage(char *buf, size_t n)
{
    struct timespec ts;
    struct tm tmv;
    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tmv);
    size_t l = strftime(buf, n, "%Y-%m-%d %H:%M:%S", &tmv);
    snprintf(buf + l, n - l, ".%03ld", ts.tv_nsec / 1000000);
}

static void log_poster(MsgLog *m)
{
    sem_wait(&semLibre);                          /* bloque si la file est pleine */
    pthread_mutex_lock(&mutexLog);
    fileLog[logQueue] = *m;
    logQueue = (logQueue + 1) % TAILLE_LOG;
    pthread_mutex_unlock(&mutexLog);
    sem_post(&semMsg);                            /* reveille le journal */
}

static void journaliser(int agence, int guichet, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
#include <stdarg.h>
static void journaliser(int agence, int guichet, const char *fmt, ...)
{
    MsgLog m;
    char ts[40], corps[160];
    va_list ap;

    m.fin = 0;
    horodatage(ts, sizeof(ts));
    va_start(ap, fmt);
    vsnprintf(corps, sizeof(corps), fmt, ap);
    va_end(ap);
    snprintf(m.texte, sizeof(m.texte), "[%s] Agence %d | Guichet %d | %s", ts, agence + 1, guichet + 1, corps);
    log_poster(&m);
}

static void *thread_journal(void *arg)
{
    (void)arg;
    FILE *f = fopen("journal.log", "w");
    if (!f) { perror("journal.log"); exit(1); }

    for (;;) {
        sem_wait(&semMsg);                        /* attend un message */
        MsgLog m = fileLog[logTete];              /* seul consommateur : pas de mutex en lecture */
        logTete = (logTete + 1) % TAILLE_LOG;
        sem_post(&semLibre);
        if (m.fin) break;
        fprintf(f, "%s\n", m.texte);              /* une ligne = un fprintf : jamais melange */
    }
    fclose(f);
    return NULL;
}

/* ------------------------------------------------------------------ */
/*  Operations sur la base                                            */
/* ------------------------------------------------------------------ */
static int chercher_libre(int t)
{
    for (int p = 0; p < NB_PLACES; p++)
        if (base.trajets[t].places[p] == 0) return p;
    return -1;
}

static void vendre(int t, int p, int client)
{
    if (base.trajets[t].places[p] != 0) {         /* ne doit JAMAIS arriver */
        pthread_mutex_lock(&verrouStats);
        conflits++;
        pthread_mutex_unlock(&verrouStats);
    }
    base.trajets[t].places[p] = client;
    pthread_mutex_lock(&base.verrouCompteurs);
    base.billetsVendus++;
    pthread_mutex_unlock(&base.verrouCompteurs);
}

/* l'appelant ne tient PAS le verrou */
static int reserver(int t, int client)
{
    int p;
    pthread_rwlock_wrlock(&base.trajets[t].verrou);   /* AVANT la recherche de la place */
    p = chercher_libre(t);
    if (p != -1) {
        usleep(300);                                  /* traitement */
        vendre(t, p, client);
    }
    pthread_rwlock_unlock(&base.trajets[t].verrou);
    return p;
}

static int annuler(int t, int client)
{
    int trouve = -1;
    pthread_rwlock_wrlock(&base.trajets[t].verrou);
    for (int p = 0; p < NB_PLACES; p++) {
        if (base.trajets[t].places[p] == client) { trouve = p; break; }
    }
    if (trouve != -1) {
        usleep(300);
        base.trajets[t].places[trouve] = 0;
        pthread_mutex_lock(&base.verrouCompteurs);
        base.annulations++;
        pthread_mutex_unlock(&base.verrouCompteurs);
    }
    pthread_rwlock_unlock(&base.trajets[t].verrou);
    return trouve;
}

static int consulter(int t)
{
    int libres = 0;
    pthread_rwlock_rdlock(&base.trajets[t].verrou);   /* plusieurs lecteurs en meme temps */
    for (int p = 0; p < NB_PLACES; p++)
        if (base.trajets[t].places[p] == 0) libres++;
    usleep(100);
    pthread_rwlock_unlock(&base.trajets[t].verrou);
    return libres;
}

/* aller-retour : on verrouille TOUJOURS le plus petit indice d'abord
 * (ordre global -> pas d'interblocage). Retourne 0 ou -1. */
static int reserver_aller_retour(int t1, int t2, int client)
{
    int a = t1 < t2 ? t1 : t2;
    int b = t1 < t2 ? t2 : t1;
    int res = -1;

    pthread_rwlock_wrlock(&base.trajets[a].verrou);
    pthread_rwlock_wrlock(&base.trajets[b].verrou);

    int p1 = chercher_libre(t1);
    int p2 = chercher_libre(t2);
    if (p1 != -1 && p2 != -1) {           /* tout ou rien : pas de demi-billet */
        usleep(300);
        vendre(t1, p1, client);
        vendre(t2, p2, client);
        res = 0;
    }

    pthread_rwlock_unlock(&base.trajets[b].verrou);
    pthread_rwlock_unlock(&base.trajets[a].verrou);
    return res;
}

/* ------------------------------------------------------------------ */
/*  Threads guichets et receptions                                    */
/* ------------------------------------------------------------------ */
typedef struct { int agence; int guichet; } ArgGuichet;

static void *thread_guichet(void *a)
{
    ArgGuichet *arg = (ArgGuichet *)a;
    int ag = arg->agence, g = arg->guichet;

    for (;;) {
        Requete r = retirer(&tampons[ag]);
        if (r.type == REQ_POISON)                     /* fin de service propre */
            break;

        switch (r.type) {
        case REQ_RESERVATION: {
            int p = reserver(r.trajet, r.client);
            if (p >= 0) journaliser(ag, g, "RESERVATION client %d, %s : OK place %d", r.client, NOMS[r.trajet], p + 1);
            else        journaliser(ag, g, "RESERVATION client %d, %s : ECHEC trajet complet", r.client, NOMS[r.trajet]);
            break;
        }
        case REQ_ANNULATION: {
            int p = annuler(r.trajet, r.client);
            if (p >= 0) journaliser(ag, g, "ANNULATION client %d, %s : OK place %d liberee", r.client, NOMS[r.trajet], p + 1);
            else        journaliser(ag, g, "ANNULATION client %d, %s : ECHEC aucune reservation", r.client, NOMS[r.trajet]);
            break;
        }
        case REQ_CONSULTATION: {
            int n = consulter(r.trajet);
            journaliser(ag, g, "CONSULTATION %s : %d places libres", NOMS[r.trajet], n);
            break;
        }
        case REQ_ALLER_RETOUR: {
            int ok = reserver_aller_retour(r.trajet, r.trajet2, r.client);
            if (ok == 0) journaliser(ag, g, "ALLER-RETOUR client %d, %s / %s : OK", r.client, NOMS[r.trajet], NOMS[r.trajet2]);
            else         journaliser(ag, g, "ALLER-RETOUR client %d, %s / %s : ECHEC places insuffisantes", r.client, NOMS[r.trajet], NOMS[r.trajet2]);
            break;
        }
        }
        pthread_mutex_lock(&verrouStats);
        opsTraitees++;
        pthread_mutex_unlock(&verrouStats);
    }
    return NULL;
}

/* repartition d'un total entre les agences (300 -> 100,100,100 ; 50 -> 17,17,16 ...) */
static int part(int total, int agence)
{
    return total / NB_AGENCES + (agence < total % NB_AGENCES ? 1 : 0);
}

static void *thread_reception(void *a)
{
    int ag = *(int *)a;
    unsigned int graine = 2024 + ag * 101;

    int nres = part(TOTAL_RESERVATIONS, ag);
    int nann = part(TOTAL_ANNULATIONS, ag);
    int ncon = part(TOTAL_CONSULTATIONS, ag);
    int nar  = part(TOTAL_ALLER_RETOUR, ag);

    Requete *res = malloc(sizeof(Requete) * nres);
    Requete *autres = malloc(sizeof(Requete) * (nann + ncon + nar));
    int na = 0;

    /* reservations de cette agence : clients 1000*(agence+1)+k */
    for (int k = 0; k < nres; k++) {
        res[k].type = REQ_RESERVATION;
        res[k].trajet = rand_r(&graine) % NB_TRAJETS;
        res[k].trajet2 = -1;
        res[k].client = 1000 * (ag + 1) + k + 1;
    }
    /* annulations : on annule des clients deja emis (les premiers, donc probablement servis) */
    for (int k = 0; k < nann; k++) {
        autres[na].type = REQ_ANNULATION;
        autres[na].trajet = res[k].trajet;
        autres[na].trajet2 = -1;
        autres[na].client = res[k].client;
        na++;
    }
    for (int k = 0; k < ncon; k++) {
        autres[na].type = REQ_CONSULTATION;
        autres[na].trajet = rand_r(&graine) % NB_TRAJETS;
        autres[na].trajet2 = -1;
        autres[na].client = 0;
        na++;
    }
    for (int k = 0; k < nar; k++) {
        int t1 = rand_r(&graine) % NB_TRAJETS;
        int t2 = (t1 + 1 + rand_r(&graine) % (NB_TRAJETS - 1)) % NB_TRAJETS;   /* t2 != t1 */
        autres[na].type = REQ_ALLER_RETOUR;
        autres[na].trajet = t1;
        autres[na].trajet2 = t2;
        autres[na].client = 1000 * (ag + 1) + 500 + k + 1;
        na++;
    }
    /* melange de Fisher-Yates des demandes non-reservation */
    for (int i = na - 1; i > 0; i--) {
        int j = rand_r(&graine) % (i + 1);
        Requete tmp = autres[i]; autres[i] = autres[j]; autres[j] = tmp;
    }

    /* envoi : d'abord les reservations, puis le reste */
    for (int k = 0; k < nres + na && !arret; k++) {
        Requete r = (k < nres) ? res[k] : autres[k - nres];
        deposer(&tampons[ag], r);
        pthread_mutex_lock(&verrouStats);
        demandesEnvoyees++;
        pthread_mutex_unlock(&verrouStats);
    }

    /* une demande "poison" par guichet */
    Requete poison = { REQ_POISON, 0, 0, 0 };
    for (int g = 0; g < NB_GUICHETS; g++)
        deposer(&tampons[ag], poison);

    free(res);
    free(autres);
    return NULL;
}

/* ------------------------------------------------------------------ */
/*  Bonus : statistiques et SIGINT                                    */
/* ------------------------------------------------------------------ */
static void *thread_stats(void *arg)
{
    (void)arg;
    int tic = 0;
    while (!fin_stats) {
        usleep(100000);
        if (++tic % 10) continue;                 /* une ligne par seconde */
        printf("[stats]");
        for (int t = 0; t < NB_TRAJETS; t++) {
            int occ = 0;
            pthread_rwlock_rdlock(&base.trajets[t].verrou);
            for (int p = 0; p < NB_PLACES; p++) if (base.trajets[t].places[p]) occ++;
            pthread_rwlock_unlock(&base.trajets[t].verrou);
            printf(" T%d=%d%%", t + 1, occ * 100 / NB_PLACES);
        }
        printf("\n");
    }
    return NULL;
}

static void gestionnaire_sigint(int sig)
{
    (void)sig;
    arret = 1;
}

/* ------------------------------------------------------------------ */
/*  main                                                              */
/* ------------------------------------------------------------------ */
static int compter_lignes(const char *nom)
{
    FILE *f = fopen(nom, "r");
    if (!f) return -1;
    int n = 0, c;
    while ((c = fgetc(f)) != EOF) if (c == '\n') n++;
    fclose(f);
    return n;
}

int main(int argc, char *argv[])
{
    int avec_stats = (argc > 1 && strcmp(argv[1], "--stats") == 0);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = gestionnaire_sigint;
    sigaction(SIGINT, &sa, NULL);

    /* --- initialisation --- */
    pthread_rwlockattr_t attr;
    pthread_rwlockattr_init(&attr);
    pthread_rwlockattr_setkind_np(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);  /* pas de famine des redacteurs */

    memset(&base, 0, sizeof(base));
    for (int t = 0; t < NB_TRAJETS; t++) {
        strncpy(base.trajets[t].nom, NOMS[t], sizeof(base.trajets[t].nom) - 1);
        pthread_rwlock_init(&base.trajets[t].verrou, &attr);
    }
    pthread_rwlockattr_destroy(&attr);
    pthread_mutex_init(&base.verrouCompteurs, NULL);

    for (int a = 0; a < NB_AGENCES; a++) tampon_init(&tampons[a]);
    sem_init(&semLibre, 0, TAILLE_LOG);
    sem_init(&semMsg, 0, 0);

    /* --- creation des threads --- */
    pthread_t th_journal, th_stats;
    pthread_t th_recep[NB_AGENCES];
    pthread_t th_guich[NB_AGENCES][NB_GUICHETS];
    int       id_recep[NB_AGENCES];
    ArgGuichet arg_g[NB_AGENCES][NB_GUICHETS];

    pthread_create(&th_journal, NULL, thread_journal, NULL);
    if (avec_stats) pthread_create(&th_stats, NULL, thread_stats, NULL);

    for (int a = 0; a < NB_AGENCES; a++) {
        for (int g = 0; g < NB_GUICHETS; g++) {
            arg_g[a][g].agence = a;
            arg_g[a][g].guichet = g;
            pthread_create(&th_guich[a][g], NULL, thread_guichet, &arg_g[a][g]);
        }
        id_recep[a] = a;
        pthread_create(&th_recep[a], NULL, thread_reception, &id_recep[a]);
    }

    /* --- attente de la fin --- */
    for (int a = 0; a < NB_AGENCES; a++) pthread_join(th_recep[a], NULL);
    for (int a = 0; a < NB_AGENCES; a++)
        for (int g = 0; g < NB_GUICHETS; g++)
            pthread_join(th_guich[a][g], NULL);

    MsgLog fin;                                   /* tous les guichets ont fini : on arrete le journal */
    memset(&fin, 0, sizeof(fin));
    fin.fin = 1;
    log_poster(&fin);
    pthread_join(th_journal, NULL);

    if (avec_stats) { fin_stats = 1; pthread_join(th_stats, NULL); }

    /* --- bilan et verifications --- */
    int occupees = 0;
    printf("\n=========== BILAN FINAL ===========\n");
    for (int t = 0; t < NB_TRAJETS; t++) {
        int occ = 0;
        for (int p = 0; p < NB_PLACES; p++) if (base.trajets[t].places[p]) occ++;
        occupees += occ;
        printf("  %-20s : %2d/%d places occupees\n", NOMS[t], occ, NB_PLACES);
    }
    printf("  billets vendus = %d | annulations = %d | places occupees = %d\n",
           base.billetsVendus, base.annulations, occupees);
    printf("  demandes envoyees = %d | demandes traitees = %d\n", demandesEnvoyees, opsTraitees);
    if (arret) printf("  (arret demande par SIGINT : arret propre)\n");

    int lignes = compter_lignes("journal.log");

    printf("\n=========== VERIFICATIONS ===========\n");
    printf("  1. aucune place attribuee a deux clients ........ %s (conflits = %d)\n",
           conflits == 0 ? "OK" : "ECHEC", conflits);
    printf("  2. vendus - annulations = places occupees ....... %s (%d - %d = %d, occupees = %d)\n",
           (base.billetsVendus - base.annulations == occupees) ? "OK" : "ECHEC",
           base.billetsVendus, base.annulations, base.billetsVendus - base.annulations, occupees);
    printf("  3. aucun interblocage (tous les join retournes) . OK\n");
    printf("  4. journal.log : une ligne par operation ........ %s (%d lignes, %d operations)\n",
           (lignes == opsTraitees && opsTraitees == demandesEnvoyees) ? "OK" : "ECHEC", lignes, opsTraitees);

    /* --- destruction des ressources --- */
    int erreurs = 0;
    for (int t = 0; t < NB_TRAJETS; t++)
        erreurs += (pthread_rwlock_destroy(&base.trajets[t].verrou) != 0);
    erreurs += (pthread_mutex_destroy(&base.verrouCompteurs) != 0);
    erreurs += (pthread_mutex_destroy(&mutexLog) != 0);
    erreurs += (pthread_mutex_destroy(&verrouStats) != 0);
    erreurs += (sem_destroy(&semLibre) != 0);
    erreurs += (sem_destroy(&semMsg) != 0);
    for (int a = 0; a < NB_AGENCES; a++) {
        erreurs += (pthread_mutex_destroy(&tampons[a].mutex) != 0);
        erreurs += (pthread_cond_destroy(&tampons[a].pasPlein) != 0);
        erreurs += (pthread_cond_destroy(&tampons[a].pasVide) != 0);
    }
    printf("  5. destruction mutex / semaphores / conditions .. %s (%d erreur(s))\n",
           erreurs == 0 ? "OK" : "ECHEC", erreurs);

    return 0;
}
