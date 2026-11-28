# Makefile - Mini projet SE2 : reservation de billets multi-agences
CC     = gcc
CFLAGS = -Wall -Wextra -O0 -g
LIBS   = -pthread

PROGS  = partie1 partie2 partie3 partie5 projet

all: $(PROGS)

partie1: partie1.c commun.h
	$(CC) $(CFLAGS) partie1.c -o partie1 $(LIBS)
partie2: partie2.c commun.h
	$(CC) $(CFLAGS) partie2.c -o partie2 $(LIBS)
partie3: partie3.c commun.h
	$(CC) $(CFLAGS) partie3.c -o partie3 $(LIBS)
partie5: partie5.c commun.h
	$(CC) $(CFLAGS) partie5.c -o partie5 $(LIBS)
projet: projet.c
	$(CC) $(CFLAGS) projet.c -o projet $(LIBS)

# --- jeux de tests ---
test1: partie1
	@for i in 1 2 3 4 5 6 7 8 9 10; do echo -n "run $$i : "; ./partie1; done

test2: partie2
	@for i in $$(seq 1 20); do ./partie2 global; ./partie2 trajet; done

test3: partie3
	@for m in prio_lecteurs equitable rwlock rwlock_redacteur; do ./partie3 $$m; done

test5: partie5
	@for m in deadlock ordre trylock livelock; do ./partie5 $$m; done

final: projet
	./projet

clean:
	rm -f $(PROGS) journal.log

.PHONY: all test1 test2 test3 test5 final clean
