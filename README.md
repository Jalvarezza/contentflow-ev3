# ContentFlow — Pipeline Analítico NoSQL (BDY0101)

Sistema de extracción, limpieza, transformación y visualización de métricas de interacción para la plataforma **ContentFlow**, implementado con **MongoDB Atlas**, **Apache NiFi** y **MongoDB Atlas Charts**.

## Estructura del Repositorio

```text
contentflow-ev3/
├── README.md                     # Documentación y pasos de ejecución
├── docker-compose.yml            # Despliegue local de Apache NiFi
├── nifi/
│   └── flujo_contentflow.json    # Flujo NiFi exportado (GetMongo → QueryRecord → PutMongoRecord)
├── scripts/
│   └── actualizar.js             # Script ETL de agregaciones analíticas en MongoDB Atlas
└── capturas/                     # Evidencias visuales de NiFi, MongoDB y Atlas Charts