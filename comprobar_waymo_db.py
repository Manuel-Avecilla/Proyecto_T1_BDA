#!/usr/bin/env python3
"""Comprobaciones PostgreSQL para las cinco tablas del proyecto Waymo.

Instalación:
    pip install "psycopg2-binary"

Ejecución:
    python comprobar_waymo_db.py

Parámetros de conexión por defecto:
    localhost:5432, base waymo, usuario admin.

También admite las variables de entorno:
    DB_HOST, DB_PORT, DB_NAME, DB_USER y DB_PASSWORD.

Los logs se guardan automáticamente en la carpeta logs/
situada junto a este script.
"""

import argparse
import logging
import os
import sys
from pathlib import Path
from datetime import datetime

try:
    import psycopg2
    from psycopg2 import sql
    from psycopg2.extras import RealDictCursor

except ImportError:
    print('Falta psycopg2. Instala con: pip install "psycopg2-binary"')
    sys.exit(1)


# ============================================================
# CONFIGURACIÓN DE TABLAS
# ============================================================

TABLES = {
    "ride_requests": "requested_at",
    "ride_status": "event_ts",
    "vehicle_telemetry": "event_ts",
    "safety_events": "event_ts",
    "payments": "paid_at",
}


# ============================================================
# CONFIGURACIÓN DE LOGS
# ============================================================

def create_logger(log_path):
    """Configura el logger para consola y fichero."""

    logger = logging.getLogger("waymo_db_checks")
    logger.setLevel(logging.INFO)

    # Evitar duplicar handlers si se vuelve a llamar a la función.
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Salida por consola.
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)

    # Fichero nuevo para esta ejecución.
    # El modo "x" impide sobrescribir un fichero existente.
    file_handler = logging.FileHandler(
        log_path,
        mode="x",
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger


# ============================================================
# FUNCIONES AUXILIARES
# ============================================================

def table_exists(cursor, schema, table):
    """Comprueba si existe una tabla en el esquema indicado."""

    cursor.execute(
        """
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = %s
              AND table_name = %s
        ) AS present
        """,
        (schema, table),
    )

    return cursor.fetchone()["present"]


def format_cell(value, max_width=40):
    """Formatea un valor para mostrarlo limpio en la tabla."""
    if value is None:
        return "NULL"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    text = str(value).replace("\n", " ")
    if len(text) > max_width:
        return text[: max_width - 3] + "..."
    return text


def format_table(rows, max_col_width=40):
    """Convierte una lista de diccionarios en una tabla ASCII alineada."""
    headers = list(rows[0].keys())
    str_rows = [
        [format_cell(row.get(col), max_col_width) for col in headers]
        for row in rows
    ]

    # Calcular el ancho máximo de cada columna
    col_widths = [
        max(len(str(col)), *(len(r[i]) for r in str_rows))
        for i, col in enumerate(headers)
    ]

    def build_border(char="-", junction="+"):
        return junction + junction.join(char * (w + 2) for w in col_widths) + junction

    def build_row(values):
        cells = [f" {val:<{col_widths[i]}} " for i, val in enumerate(values)]
        return "|" + "|".join(cells) + "|"

    lines = [
        build_border("-"),
        build_row(headers),
        build_border("="),
    ]
    for r in str_rows:
        lines.append(build_row(r))
    lines.append(build_border("-"))

    return "\n".join(lines)


def log_rows(logger, title, rows):
    """Escribe los resultados de una consulta en formato tabla en el log."""

    logger.info("--- %s (%d filas) ---", title, len(rows))

    if not rows:
        logger.info("(sin resultados)")
        return

    table_str = format_table(rows)
    logger.info("\n%s", table_str)


# ============================================================
# COMPROBACIONES DE BASE DE DATOS
# ============================================================

def run_checks(conn, logger, schema, limit):

    logger.info("=" * 70)
    logger.info("COMPROBACIONES DE LA BASE DE DATOS WAYMO")
    logger.info(
        "Esquema: %s | Últimos registros por tabla: %s",
        schema,
        limit,
    )
    logger.info("=" * 70)

    with conn.cursor(cursor_factory=RealDictCursor) as cur:

        existing = []

        # ----------------------------------------------------
        # 1. EXISTENCIA Y RECUENTO DE REGISTROS
        # ----------------------------------------------------

        logger.info("1. RECUENTO DE REGISTROS POR TABLA")

        for table in TABLES:

            if not table_exists(cur, schema, table):
                logger.error(
                    "No existe la tabla %s.%s",
                    schema,
                    table,
                )
                continue

            existing.append(table)

            query = sql.SQL(
                "SELECT COUNT(*) AS total FROM {}.{}"
            ).format(
                sql.Identifier(schema),
                sql.Identifier(table),
            )

            cur.execute(query)

            total = cur.fetchone()["total"]

            logger.info(
                "%s: %s registros",
                table,
                total,
            )

        # ----------------------------------------------------
        # 2. ÚLTIMOS REGISTROS DE CADA TABLA
        # ----------------------------------------------------

        logger.info(
            "2. ÚLTIMOS %s REGISTROS DE CADA TABLA",
            limit,
        )

        for table in existing:

            order_col = TABLES[table]

            query = sql.SQL(
                """
                SELECT *
                FROM {}.{}
                ORDER BY {} DESC
                LIMIT %s
                """
            ).format(
                sql.Identifier(schema),
                sql.Identifier(table),
                sql.Identifier(order_col),
            )

            try:
                cur.execute(query, (limit,))

                rows = cur.fetchall()

                log_rows(
                    logger,
                    table,
                    rows,
                )

            except psycopg2.Error as exc:

                conn.rollback()

                logger.exception(
                    "No se pudieron consultar los últimos "
                    "registros de %s. Comprueba la columna %s: %s",
                    table,
                    order_col,
                    exc,
                )

        # ----------------------------------------------------
        # 3. EVENTOS DE SEGURIDAD POR TIPO Y SEVERIDAD
        # ----------------------------------------------------

        if "safety_events" in existing:

            logger.info(
                "3. EVENTOS DE SEGURIDAD POR TIPO Y SEVERIDAD"
            )

            try:
                cur.execute(
                    sql.SQL(
                        """
                        SELECT
                            event_type,
                            severity,
                            COUNT(*) AS total
                        FROM {}.{}
                        GROUP BY event_type, severity
                        ORDER BY event_type, severity
                        """
                    ).format(
                        sql.Identifier(schema),
                        sql.Identifier("safety_events"),
                    )
                )

                log_rows(
                    logger,
                    "Resumen safety_events",
                    cur.fetchall(),
                )

            except psycopg2.Error as exc:

                conn.rollback()

                logger.exception(
                    "Error consultando safety_events: %s",
                    exc,
                )

        # ----------------------------------------------------
        # 4. PAGOS AGRUPADOS POR ESTADO
        # ----------------------------------------------------

        if "payments" in existing:

            logger.info("4. PAGOS POR ESTADO")

            try:
                cur.execute(
                    sql.SQL(
                        """
                        SELECT
                            status,
                            COUNT(*) AS total
                        FROM {}.{}
                        GROUP BY status
                        ORDER BY status
                        """
                    ).format(
                        sql.Identifier(schema),
                        sql.Identifier("payments"),
                    )
                )

                log_rows(
                    logger,
                    "Resumen payments",
                    cur.fetchall(),
                )

            except psycopg2.Error as exc:

                conn.rollback()

                logger.exception(
                    "Error consultando payments: %s",
                    exc,
                )

        # ----------------------------------------------------
        # 5. RESUMEN FINAL
        # ----------------------------------------------------

        logger.info("5. RESUMEN")

        logger.info(
            "Tablas encontradas: %d de 5",
            len(existing),
        )

        if len(existing) == 5:
            logger.info("Las cinco tablas existen.")

        else:
            logger.warning(
                "Faltan una o más tablas; "
                "revisa los errores anteriores."
            )

    logger.info("=" * 70)
    logger.info("FIN DE LAS COMPROBACIONES")
    logger.info("=" * 70)


# ============================================================
# FUNCIÓN PRINCIPAL
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description=(
            "Comprueba las cinco tablas PostgreSQL "
            "del proyecto Waymo."
        )
    )

    parser.add_argument(
        "--host",
        default=os.getenv("DB_HOST", "localhost"),
    )

    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("DB_PORT", "5432")),
    )

    parser.add_argument(
        "--database",
        default=os.getenv("DB_NAME", "proyecto"),
    )

    parser.add_argument(
        "--user",
        default=os.getenv("DB_USER", "admin"),
    )

    parser.add_argument(
        "--password",
        default=os.getenv("DB_PASSWORD", "postgres123"),
    )

    parser.add_argument(
        "--schema",
        default="public",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--log-file",
        default=None,
        help=(
            "Ruta opcional del fichero de log. "
            "Por defecto se guarda en la carpeta logs/."
        ),
    )

    args = parser.parse_args()

    if args.limit < 1:
        parser.error("--limit debe ser mayor que cero")

    # --------------------------------------------------------
    # CREAR CARPETA LOGS JUNTO AL SCRIPT
    # --------------------------------------------------------

    project_dir = Path(__file__).resolve().parent

    log_dir = project_dir / "logs"

    log_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    # --------------------------------------------------------
    # GENERAR UN NOMBRE ÚNICO PARA CADA EJECUCIÓN
    # --------------------------------------------------------

    if args.log_file:

        log_path = Path(args.log_file)

        if not log_path.is_absolute():
            log_path = project_dir / log_path

        log_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

    else:

        timestamp = datetime.now().strftime(
            "%Y%m%d_%H%M%S_%f"
        )

        log_filename = (
            f"waymo_db_checks_{timestamp}.log"
        )

        log_path = log_dir / log_filename

    # --------------------------------------------------------
    # INICIALIZAR LOGGER
    # --------------------------------------------------------

    try:
        logger = create_logger(log_path)

    except OSError as exc:
        print(
            f"No se pudo crear el fichero de log: {exc}",
            file=sys.stderr,
        )
        sys.exit(1)

    logger.info("=" * 70)
    logger.info("INICIO DEL SCRIPT DE COMPROBACIÓN WAYMO")
    logger.info("Log: %s", log_path)
    logger.info("=" * 70)

    # --------------------------------------------------------
    # CONECTAR CON POSTGRESQL
    # --------------------------------------------------------

    logger.info(
        "Conectando a PostgreSQL: %s:%s/%s (usuario %s)",
        args.host,
        args.port,
        args.database,
        args.user,
    )

    try:

        conn = psycopg2.connect(
            host=args.host,
            port=args.port,
            dbname=args.database,
            user=args.user,
            password=args.password,
            connect_timeout=10,
        )

        try:

            run_checks(
                conn,
                logger,
                args.schema,
                args.limit,
            )

        finally:

            conn.close()

            logger.info("Conexión cerrada.")

    except psycopg2.OperationalError as exc:

        logger.exception(
            "No se pudo conectar a PostgreSQL: %s",
            exc,
        )

        sys.exit(2)

    except Exception as exc:

        logger.exception(
            "Error inesperado: %s",
            exc,
        )

        sys.exit(1)

    logger.info(
        "Log guardado correctamente en: %s",
        log_path,
    )

    logger.info("=" * 70)
    logger.info("SCRIPT FINALIZADO")
    logger.info("=" * 70)


# ============================================================
# PUNTO DE ENTRADA
# ============================================================

if __name__ == "__main__":
    main()