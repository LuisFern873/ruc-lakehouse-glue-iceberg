# Padrón RUC Lakehouse — AWS Glue + Apache Iceberg

Solución de ingesta del Padrón Reducido del RUC (SUNAT) en un lakehouse AWS de dos capas usando AWS Glue y tablas Apache Iceberg.

## Arquitectura

```
S3 (raw CSV)
    │
    ▼
Bronze (Raw)       → Tabla Iceberg, ingesta cruda con tipado básico de columnas
    │
    ▼
Silver (Raw Vault) → Modelo Hub / Satellite / Link con MERGE/upsert real sobre Iceberg
```

**Servicios AWS:** S3 · Glue Jobs (Spark) · Glue Data Catalog · Athena  
**Catálogo:** tablas registradas como Iceberg, consultables desde Athena

## Estructura del proyecto

```
glue_jobs/
  bronze_job.py   # Ingesta cruda del CSV a capa Bronze (append-only)
  silver_job.py   # Transformación a Raw Vault: Hub, Satellite, Link con upsert
cdk/              # Infraestructura como código (AWS CDK)
tests/
  test_bronze_properties.py  # Property-based tests (Hypothesis)
```

## Modelo Silver (Raw Vault)

| Tabla | Tipo | SCD | Descripción |
|---|---|---|---|
| `hub_contribuyente` | Hub | — | Llave de negocio: RUC (hash SHA-256) |
| `sat_contribuyente` | Satellite | SCD1 | Nombre/razón social, estado, condición de domicilio, domicilio fiscal |
| `hub_ubigeo` | Hub | — | Llave de negocio: código Ubigeo |
| `link_contribuyente_ubigeo` | Link | — | Relación contribuyente ↔ ubigeo |

> **Nota sobre Ubigeo:** se modeló como entidad separada (Hub + Link) dado que representa una ubicación geográfica reutilizable, no solo un atributo descriptivo del contribuyente.

## Ejecución

Los jobs se ejecutan manualmente desde la consola de AWS Glue:

1. Subir el archivo CSV fuente a `s3://<bucket>/raw/`
2. Ejecutar `bronze_job` — carga los datos crudos en `s3://<bucket>/bronze/`
3. Ejecutar `silver_job` — construye el modelo Raw Vault en `s3://<bucket>/silver/`

## Requisitos locales (tests)

```bash
pip install -r tests/requirements.txt
pytest tests/
```

## Infraestructura (CDK)

```bash
cd cdk
pip install -r requirements.txt
cdk deploy
```
