/* Real extended-query pipeline on the private fixture. One failed implicit
   transaction between two independent successful sync groups. */
#include <libpq-fe.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void check(PGconn *c, int ok) {
    if (!ok) {
        fprintf(stderr, "pipeline mismatch: %s\n", PQerrorMessage(c));
        PQfinish(c);
        exit(1);
    }
}

int main(void) {
    PGconn *c = PQconnectdb("");
    check(c, PQstatus(c) == CONNECTION_OK);
    PGresult *r = PQexec(c, "CREATE TEMP TABLE pipe_receipt(id int PRIMARY KEY)");
    check(c, PQresultStatus(r) == PGRES_COMMAND_OK);
    PQclear(r);
    check(c, PQenterPipelineMode(c));
    const char *queries[] = {
        "INSERT INTO pipe_receipt VALUES (1)",
        "INSERT INTO pipe_receipt VALUES (2)",
        "INSERT INTO pipe_receipt VALUES (1)",
        "INSERT INTO pipe_receipt VALUES (4)",
        "INSERT INTO pipe_receipt VALUES (5)"
    };
    for (int i = 0; i < 5; i++) {
        check(c, PQsendQueryParams(c, queries[i], 0, NULL, NULL, NULL, NULL, 0));
        if (i == 0 || i == 3 || i == 4) check(c, PQpipelineSync(c));
    }
    ExecStatusType expected[] = {
        PGRES_COMMAND_OK, PGRES_PIPELINE_SYNC, PGRES_COMMAND_OK, PGRES_FATAL_ERROR,
        PGRES_PIPELINE_ABORTED, PGRES_PIPELINE_SYNC, PGRES_COMMAND_OK, PGRES_PIPELINE_SYNC
    };
    for (int i = 0; i < 8; ) {
        r = PQgetResult(c);
        if (!r) {
            check(c, PQstatus(c) == CONNECTION_OK);
            continue;
        }
        check(c, PQresultStatus(r) == expected[i]);
        if (i == 3) check(c, !strcmp(PQresultErrorField(r, PG_DIAG_SQLSTATE), "23505"));
        PQclear(r);
        i++;
    }
    check(c, PQexitPipelineMode(c));
    r = PQexec(c, "SELECT array_agg(id ORDER BY id) FROM pipe_receipt");
    check(c, PQresultStatus(r) == PGRES_TUPLES_OK && !strcmp(PQgetvalue(r,0,0), "{1,5}"));
    puts(PQgetvalue(r,0,0));
    PQclear(r);
    PQfinish(c);
    return 0;
}
