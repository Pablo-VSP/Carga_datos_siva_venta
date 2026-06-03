import pandas as pd
import pyodbc
from sqlalchemy import create_engine
from google.cloud import storage, bigquery
import subprocess
from datetime import date, timedelta, datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import logging

# -----------------------------------------
# LOGGING
# -----------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
log = logging.getLogger(__name__)

# -----------------------------------------
# VARIABLES DE ENTORNO
# -----------------------------------------

servers = [
    'MEYAPPWNV007',
    'CQQAPPWNV006',
    'COVAPPWNV006',
    'APPSC010',
    'APPSC002',
    'OAOAPPWNV001',
    'APPSC068',
    'APPSC043',
    'APPSC044',
    'SIVAWAPRVOABA01',
    'APPSC012',
    'APPSC041',
    'APPSC005',
    'APPSC017',
    'ADOTEXWSSIVA02',
    'APPSC007',
    'APPSC015',
    'VHTAPPWN004',
    'ADOACAPRWSVA01',
    'SIVAWABPRPUVD1',
    'SIVAWABPRPUTR1',
    'sivaprwabhg1',
    'SIVAPRWSABAUMO'
]

database = "venta_abordo"

fecha_inicio = f"{date.today() - timedelta(days=2):%Y-%m-%d}T00:00:00"
fecha_fin = f"{date.today() - timedelta(days=2):%Y-%m-%d}T23:59:59"
# fecha_inicio = "2026-05-28T00:00:00"
# fecha_fin = "2026-05-30T23:59:59"

usuario = "siiabsa"
password = "satrackitacccit"

PROJECT_ID = "proy-vsp-siva-indicadores-v1"

# Número máximo de reintentos para servidores fallidos
MAX_RETRIES = 3
# Segundos de espera entre reintentos
RETRY_DELAY = 10

fecha_inicio_object = datetime.strptime(fecha_inicio, "%Y-%m-%dT%H:%M:%S").date()
fecha_fin_object = datetime.strptime(fecha_fin, "%Y-%m-%dT%H:%M:%S").date()
log.info(f"Fecha inicio: {fecha_inicio_object}")
log.info(f"Fecha fin:    {fecha_fin_object}")


# -----------------------------------------
# HELPERS
# -----------------------------------------

def create_sql_engine(server, database, user, password):
    connection_string = (
        f"mssql+pyodbc://{user}:{password}@{server}/{database}"
        "?driver=ODBC+Driver+17+for+SQL+Server"
    )
    return create_engine(connection_string)


def consultar_servidor(server):
    """
    Consulta un servidor y devuelve (server, df).
    Si falla, devuelve (server, DataFrame vacío).
    """
    try:
        engine = create_sql_engine(server, database, usuario, password)
        
        servers_especiales = {"APPSC043", "SIVAWAPRVOABA01"}

        if server in servers_especiales:
            tabla_tipoventa = "TIPODEVENTAX"
            tabla_boletos = "BOLETOSB"
        else:
            tabla_tipoventa = "TIPODEVENTA"
            tabla_boletos = "VENTAABORDOBOL"

        query = f"""
            SELECT  
                SERVERPROPERTY('MachineName') AS SERVIDOR
                ,UPPER(REPLACE (B.DESCRIPCION , ',' ,''))AS TRAMO
                ,ISNULL(UPPER (REPLACE (B.NUMEROTRAMO , ',' ,'')), 0) AS NUMEROTRAMO
                ,A.IDSECUENCIA AS SECUENCIA
                ,A.ORIGENVIAJE AS VIAJE_POBLACION_ORIGEN_ID
                ,A.DESTINOVIAJE AS VIAJE_POBLACION_DESTINO_ID
                ,UPPER(REPLACE (D1.DESCRIPCION, ',' ,'')) AS VIAJE_POBLACION_ORIGEN
                ,UPPER(REPLACE (D2.DESCRIPCION, ',' ,'')) AS VIAJE_POBLACION_DESTINO
                ,A.VIA AS VIAJE_VIA
                ,A.FECHAVIAJE AS VIAJE_FECHA
                ,A.FOLIO
                ,A.FECHAHORA AS VENTA_FECHAHORA
                ,A.ORIGEN AS VENTA_POBLACION_ORIGEN_ID	
                ,A.DESTINO AS VENTA_POBLACION_DESTINO_ID
                ,UPPER(REPLACE(E1.DESCRIPCION, ',' ,'') )AS VENTA_POBLACION_ORIGEN
                ,UPPER(REPLACE(E2.DESCRIPCION, ',' ,'')) AS VENTA_POBLACION_DESTINO	
                ,A.OPERADOR AS OPERADOR_ID	
                ,UPPER(REPLACE (F.NOMBRE, ',' ,'')) AS OPERADOR_NOMBRE
                ,A.TIPOBOL AS TIPO_VENTA_ID 
                ,G.CLAVETIPOVENTA AS TIPO_VENTA_CLAVE
                ,UPPER(G.DESCRIPCION) AS TIPO_VENTA_DESCRIPCION
                ,A.TIPODESCTO AS DESCUENTO_ID
                ,H.CLAVEDESCUENTO AS DESCUENTO_CLAVE
                ,UPPER(H.DESCRIPCION) AS DESCUENTO_DESCRIPCION
                ,H.PORCETAJE AS DESCUENTO_PORCENTAJE
                ,A.IMPORTE AS IMPORTE
                ,A.BASE AS BASE
                ,A.IVA AS IVA
                ,DAY(A.FECHAHORA) AS VENTA_DIA
                ,MONTH(A.FECHAHORA) AS VENTA_MES
                ,YEAR(A.FECHAHORA) AS VENTA_ANIO
                ,DATEPART (HOUR, A.FECHAHORA) AS VENTA_HORA
                ,DATEPART (MINUTE,A.FECHAHORA) AS VENTA_MINUTE
                ,DATEPART (WEEK,A.FECHAHORA) AS VENTA_SEMANA
                ,DATEPART (DW, A.FECHAHORA) AS VENTA_DIA_SEMANA_ID
                ,DAY(A.FECHAVIAJE) AS VIAJE_DIA
                ,MONTH(A.FECHAVIAJE) AS VIAJE_MES
                ,YEAR(A.FECHAVIAJE) AS VIAJE_ANIO
                ,DATEPART(HOUR,A.FECHAVIAJE) AS VIAJE_HORA
                ,DATEPART(MINUTE,A.FECHAVIAJE) AS VIAJE_MINUTE
                ,DATEPART (WEEK,A.FECHAVIAJE) AS VIAJE_SEMANA
                ,DATEPART (DW,A.FECHAVIAJE) AS VIAJE_DIA_SEMANA_ID
                ,CONVERT(VARCHAR(10), A.FECHAHORA, 23)AS VENTA_FECHA_DATE
                ,CONVERT(VARCHAR(10),A.FECHAVIAJE, 23) AS VIAJE_FECHA_DATE
                ,A.AUTOBUS AS AUTOBUS
                ,UPPER(REPLACE (D3.DESCRIPCION, ',' ,'')) AS VIA_DESCRIPCION
                ,ISNULL(C1.SECUENCIA, 0) AS TRAMO_ORIGEN_SECUENCIA
                ,ISNULL(C1.KMSREAL, 0) AS TRAMO_ORIGEN_KILOMETROS
                ,ISNULL(C2.SECUENCIA, 0) AS TRAMO_DESTINO_SECUENCIA
                ,ISNULL(C2.KMSREAL, 0) AS TRAMO_DESTINO_KILOMETROS
            FROM {tabla_boletos} AS A  -- BOLETOS
                LEFT JOIN MTRTRAMOS AS B ON A.NUMEROTRAMO = B.NUMEROTRAMO -- RUTAS
                LEFT JOIN TRAMOS AS C1 ON A.NUMEROTRAMO = C1.NUMEROTRAMO
                    AND A.ORIGEN = C1.IDPOB
                LEFT JOIN TRAMOS AS C2 ON A.NUMEROTRAMO = C2.NUMEROTRAMO
                    AND A.DESTINO = C2.IDPOB
                LEFT JOIN POBLACIONES AS D1 ON A.ORIGENVIAJE = D1.IDPOB
                LEFT JOIN POBLACIONES AS D2 ON A.DESTINOVIAJE = D2.IDPOB
                LEFT JOIN POBLACIONES AS D3 ON A.VIA = D3.IDPOB	
                LEFT JOIN POBLACIONES AS E1 ON A.ORIGEN = E1.IDPOB
                LEFT JOIN POBLACIONES AS E2 ON A.DESTINO = E2.IDPOB
                LEFT JOIN OPERADORES AS F ON A.OPERADOR = F.CVEEMP
                LEFT JOIN {tabla_tipoventa} AS G ON A.TIPOBOL = G.IDTIPOVENTA
                LEFT JOIN DESCUENTOS AS H ON A.TIPODESCTO = H.IDDESCUENTO
            WHERE FECHAHORA BETWEEN '{fecha_inicio}' AND '{fecha_fin}'
            ORDER BY FECHAHORA ASC
            """

        df = pd.read_sql(query, engine)
        log.info(f"  ✓ {server} → {len(df)} filas")
        return server, df

    except Exception as e:
        log.error(f"  ✗ {server}: {e}")
        return server, pd.DataFrame()


# -----------------------------------------
# EJECUCIÓN PARALELA CON REINTENTOS
# -----------------------------------------

def ejecutar_con_reintentos(servers_list, max_workers=10, max_retries=MAX_RETRIES, retry_delay=RETRY_DELAY):
    """
    Ejecuta consultas en paralelo. Si algún servidor falla,
    limpia sus datos del resultado y reintenta hasta max_retries veces.
    Devuelve (dict servidor→df, lista de servidores que nunca respondieron).
    """
    resultados = {}          # server -> df exitoso
    pendientes = list(servers_list)

    for intento in range(1, max_retries + 1):
        if not pendientes:
            break

        log.info(f"\n{'='*50}")
        log.info(f"Intento {intento}/{max_retries} — {len(pendientes)} servidor(es) pendiente(s)")
        log.info(f"{'='*50}")

        fallidos_este_intento = []

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {executor.submit(consultar_servidor, s): s for s in pendientes}

            for future in as_completed(futures):
                server, df = future.result()

                if not df.empty:
                    # Si el servidor ya tenía datos de un intento anterior, los reemplazamos
                    if server in resultados:
                        log.info(f"  ↺ {server}: reemplazando datos del intento anterior")
                    resultados[server] = df
                else:
                    fallidos_este_intento.append(server)
                    # Aseguramos que no queden datos parciales/corruptos de este servidor
                    if server in resultados:
                        log.warning(f"  ⚠ {server}: falló en reintento, eliminando datos previos")
                        del resultados[server]

        pendientes = fallidos_este_intento

        if pendientes and intento < max_retries:
            log.warning(f"Servidores fallidos: {pendientes}. Reintentando en {retry_delay}s...")
            time.sleep(retry_delay)

    servidores_sin_datos = pendientes  # los que nunca respondieron tras todos los intentos
    return resultados, servidores_sin_datos


# -----------------------------------------
# VALIDACIÓN: todos los servidores deben estar
# -----------------------------------------

def validar_cobertura(resultados, servers_esperados):
    """
    Verifica que todos los servidores esperados tienen datos.
    Devuelve (ok: bool, faltantes: list).
    """
    # El campo SERVIDOR en el df puede diferir del nombre de conexión (SERVERPROPERTY),
    # así que validamos por las claves del dict de resultados.
    faltantes = [s for s in servers_esperados if s not in resultados]
    return len(faltantes) == 0, faltantes


# -----------------------------------------
# TRANSFORMACIÓN DE TIPOS
# -----------------------------------------

def transformar_tipos(df):
    df = df.astype({
        "SERVIDOR": "string",
        "TRAMO": "string",
        "NUMEROTRAMO": "Int64",
        "SECUENCIA": "Int64",
        "VIAJE_POBLACION_ORIGEN_ID": "Int64",
        "VIAJE_POBLACION_DESTINO_ID": "Int64",
        "VIAJE_POBLACION_ORIGEN": "string",
        "VIAJE_POBLACION_DESTINO": "string",
        "VIAJE_VIA": "Int64",
        "FOLIO": "Int64",
        "VENTA_POBLACION_ORIGEN_ID": "Int64",
        "VENTA_POBLACION_DESTINO_ID": "Int64",
        "VENTA_POBLACION_ORIGEN": "string",
        "VENTA_POBLACION_DESTINO": "string",
        "OPERADOR_ID": "Int64",
        "OPERADOR_NOMBRE": "string",
        "TIPO_VENTA_ID": "Int64",
        "TIPO_VENTA_CLAVE": "string",
        "TIPO_VENTA_DESCRIPCION": "string",
        "DESCUENTO_ID": "Int64",
        "DESCUENTO_CLAVE": "string",
        "DESCUENTO_DESCRIPCION": "string",
        "DESCUENTO_PORCENTAJE": "Int64",
        "IMPORTE": "float",
        "BASE": "float",
        "IVA": "float",
        "VENTA_DIA": "Int64",
        "VENTA_MES": "Int64",
        "VENTA_ANIO": "Int64",
        "VENTA_HORA": "Int64",
        "VENTA_MINUTE": "Int64",
        "VENTA_SEMANA": "Int64",
        "VENTA_DIA_SEMANA_ID": "Int64",
        "VIAJE_DIA": "Int64",
        "VIAJE_MES": "Int64",
        "VIAJE_ANIO": "Int64",
        "VIAJE_HORA": "Int64",
        "VIAJE_MINUTE": "Int64",
        "VIAJE_SEMANA": "Int64",
        "VIAJE_DIA_SEMANA_ID": "Int64",
        "AUTOBUS": "Int64",
        "VIA_DESCRIPCION": "string",
        "TRAMO_ORIGEN_SECUENCIA": "Int64",
        "TRAMO_ORIGEN_KILOMETROS": "float",
        "TRAMO_DESTINO_SECUENCIA": "Int64",
        "TRAMO_DESTINO_KILOMETROS": "float"
    })

    df["VIAJE_FECHA"] = pd.to_datetime(df["VIAJE_FECHA"], errors="coerce")
    df["VENTA_FECHAHORA"] = pd.to_datetime(df["VENTA_FECHAHORA"], errors="coerce")
    df["VENTA_FECHA_DATE"] = pd.to_datetime(df["VENTA_FECHA_DATE"], errors="coerce").dt.date
    df["VIAJE_FECHA_DATE"] = pd.to_datetime(df["VIAJE_FECHA_DATE"], errors="coerce").dt.date

    return df


# -----------------------------------------
# CARGA A GCS Y BIGQUERY
# -----------------------------------------

def cargar_gcs_bigquery(df_total, file_path):
    # Subir CSV a GCS
    bucket_name = "proy-vsp-siva-indicadores-bd-json-v1"
    destination_blob_name = f"Procesados/V4/{file_path}"

    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(destination_blob_name)
    blob.upload_from_filename(file_path)
    log.info(f"Archivo subido a GCS: gs://{bucket_name}/{destination_blob_name}")

    # Cargar a BigQuery via bq CLI
    cmd_bq = [
        "bq", "load",
        "--noreplace",
        "--source_format=CSV",
        "proy-vsp-siva-indicadores-v1:intermedio_siva_data.data_siva_venta_v4",
        file_path,
        "schema_mytools.json"
    ]
    log.info("Ejecutando carga a BigQuery...")
    subprocess.run(cmd_bq, shell=True, check=True)
    log.info("Carga a BigQuery completada")

    # Queries de transformación en BigQuery
    bq_client = bigquery.Client(project=PROJECT_ID)
    queries = [
        (
            "Insertar en tabla final",
            f"""
            INSERT INTO intermedio_siva_data.data_siva_venta_v3
            SELECT * FROM intermedio_siva_data.data_siva_venta_v4
            WHERE VENTA_FECHA_DATE BETWEEN '{fecha_inicio_object}' AND '{fecha_fin_object}'
            """
        ),
        (
            "Limpiar resumen de viajes",
            """
            DELETE FROM intermedio_siva_data.data_viaje_resumen_v1
            WHERE VENTA_FECHA_DATE > '2019-01-01'
            """
        ),
        (
            "Insertar resumen de viajes",
            """
            INSERT INTO intermedio_siva_data.data_viaje_resumen_v1
            SELECT * FROM intermedio_siva_data.vis_viaje_resumen_v2
            """
        ),
        (
            "Limpiar tabla de paso",
            """
            DELETE FROM intermedio_siva_data.data_siva_venta_v4
            WHERE VENTA_FECHA_DATE > '2019-01-01'
            """
        ),
    ]

    for nombre, query in queries:
        log.info(f"Ejecutando: {nombre}...")
        job = bq_client.query(query)
        job.result()
        log.info(f"  ✓ {nombre} completada")


# -----------------------------------------
# PIPELINE PRINCIPAL
# -----------------------------------------

def run_pipeline():
    log.info("=" * 60)
    log.info("INICIANDO PIPELINE DE CARGA DE VENTAS")
    log.info(f"Servidores esperados: {len(servers)}")
    log.info("=" * 60)

    # 1. Consultar todos los servidores con reintentos
    resultados, servidores_fallidos = ejecutar_con_reintentos(
        servers, max_workers=10, max_retries=MAX_RETRIES, retry_delay=RETRY_DELAY
    )

    # 2. Validar cobertura completa
    ok, faltantes = validar_cobertura(resultados, servers)

    log.info("\n" + "=" * 60)
    log.info(f"RESUMEN DE CONSULTAS")
    log.info(f"  Servidores exitosos : {len(resultados)}/{len(servers)}")
    log.info(f"  Servidores fallidos : {len(faltantes)}")
    if faltantes:
        for s in faltantes:
            log.warning(f"    - {s}")
    log.info("=" * 60)

    if not ok:
        log.error(
            f"PIPELINE ABORTADO: {len(faltantes)} servidor(es) no respondieron tras "
            f"{MAX_RETRIES} intentos: {faltantes}\n"
            "No se enviará información incompleta a GCS/BigQuery."
        )
        raise RuntimeError(f"Servidores sin datos: {faltantes}")

    # 3. Consolidar
    df_total = pd.concat(list(resultados.values()), ignore_index=True)
    log.info(f"Total registros consolidados: {len(df_total)}")

    # 4. Transformar tipos
    df_total = transformar_tipos(df_total)

    # 5. Guardar CSV
    file_path = f"VENTAS_{date.today() - timedelta(days=2):%d%m%Y}.csv"
    df_total.to_csv(file_path, header=False, index=False)
    log.info(f"CSV guardado: {file_path}")

    # 6. Cargar a GCS y BigQuery
    cargar_gcs_bigquery(df_total, file_path)

    log.info("\n✓ PIPELINE COMPLETADO EXITOSAMENTE")


if __name__ == "__main__":
    run_pipeline()
