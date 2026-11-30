# Plataforma de Analisis Bancario

Plataforma de datos bancarios construida con **Azure Databricks, Apache Spark, Delta Lake, and Unity Catalog**. Este proyecto muesta como ingestar, transformar, validar, modelar y analizar datos bancarios usando una Arquitectura Medallion escalable.

## Project Overview

La pltaforma procesa datos bancarios, incluyendo clientes, cuentas, agencias y transacciones financieras.

Se implementa un completo piepeline de datos desde la ingesta de datos brutos hasta los datasets analiticos, incorporando controles de calidad de datos, patrones de procesamiento incrementa, optimización de rendimiento y orquestación de workflow.

## Arquitectura

La solución sigue la Arquitectura Medallion:

```mermaid
flowchart TD
    A[Raw Data<br/>CSV and JSONL] --> B[Bronze Layer]
    B --> C[Silver Layer]
    C --> D[Gold Dimensional Model]
    D --> E[Gold Analytics]
    E --> F[Data Quality Validation]

    G[Databricks Workflows] --> B
    G --> C
    G --> D
    G --> E
    G --> F
```

### Capa Bronze
- Ingesta archivos CSV and JSONL.
- Almacena datos en tabla Delta.
- Adiciona metadatos de ingesta.
- Guardan las fuentes de datos para downstream processing.

### Capa Silver
- Limpia y estandariza entidades bancarias.
- Valida tipos de datos y reglas de negocio.
- Manejo de duplicados y registros invalidos.
- Separa los registros rechazados en tablas de cuarentena.

### Capa Gold
- Implementa un modelo dimensional con tablas de hecho y dimensiones.
- Contrucción de agregaciones analiticas para reportería de negocios.
- Admite el análisis de clientes, cuentas, transacciones, canales y estados.

## Modelo de Datos

### Tablas de Dimensiones
- `dim_customer`
- `dim_branch`
- `dim_account`
- `dim_date`

### Tabla de Hechos
- `fact_transactions`

### Tablas Analíticas
- `agg_monthly_transactions`
- `agg_transaction_status`
- `agg_transaction_type`
- `agg_channel_performance`
- `agg_customer_multichannel`

## Capacidades de Ingeniería de datos

Este proyecto demuestra:

- Ingesta de datos Batch y almacenamiento con Delta Lake.
- Limpieza y estandarización de datos con PySpark.
- Validación de calidad de datos y gestion de cuarentera.
- Modelameinto dimensional y agregaciones analíticas.
- Procesamiento incremental usando Delta MERGE.
- Implementación SCD Type 1.
- Manejo de datos con retrazo (Late-arriving).
- Simulación CDC con operaciones insert, update y delete.
- Optimización de Archivos y Delta Lake.
- Analisis de Query performance y planes de ejecución de Spark.
- Analisis de Broadcast joins, Particionamiento y data skew.
- Automatización de testeo de calidad de datos.
- Orquestación de Databricks Workflows.

## Calidad de datos

El proyecto incluye un pipeline de datos automatizado con **22 validaciones** cubriendo:

- Calidad de datos de la Capa Silver layer.
- Integridad del modelo dimensional de la Capa Gold.
- Consistencia de Hechos y Dimensiones.
- Tablas analíticas.

El pipeline almacena sus datos en:

`banco.banking_analytics.data_quality_audit`

## Orquestación

Se usa Databricks Workflows.

El pipeline principal ejecuta las siguientes tareas:

1. Bronze ingestion.
2. Silver transformations.
3. Gold dimensional modeling.
4. Gold analytics.
5. Data quality validation.

El workflow está configurado para su ejecución diaria, con reintentos y notificaciones de email.

## Performance Engineering

El proyecto explora y evalua:

- Compactación de Delta table usando OPTIMIZE.
- Z-Ordering y Liquid Clustering.
- Repartición y coalescing.
- Broadcast joins.
- Técnicas de Data skew y salting.
- Planes de consúltas de Spark y analísis de Query Profile.

## Technology Stack

| Tecnología | Objetivo |
|---|---|
| Azure Databricks | Plataforma de Ingeniería de datos |
| Apache Spark | Procesamiento de datos distribuidos |
| PySpark | Transaformación de datos |
| Delta Lake | Almacenamiento de datos |
| Unity Catalog | Organización y gobierno de datos |
| SQL | Validación y análisis de datos |
| GitHub | Source code version control |

## Estructura del Repositorio

```text
plataforma-analisis-bancario/
│
├── notebooks/
│   ├── 01_data_generation
│   ├── 02_bronze_ingestion
│   ├── 03_silver_transformations
│   ├── 04_gold_dimensional_modeling
│   ├── 05_gold_analytics
│   ├── 06_incremental_processing
│   ├── 07_performance_optimization
│   ├── 08_testing_data_quality
│   └── 09_data_quality_pipeline
│
└── README.md
```

## Status del proyecto

El pipelines principal ha sido implementado y ejecutado con exito en Azure Databricks.

El desarrollo reciente se enfoca en organizar el repositorio, codigo reusable, depliegue automático e integración CI/CD.

## Descargo de Responsabilidades

Este proyecto usa datos bancarios sinteticos con fines educativos. No contiene información real de clientes o datos bancarios confidenciales.

