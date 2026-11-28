# Monitorización de Redes Blockchain con Docker y Elastic Stack (TFM)

Este repositorio contiene la implementación práctica del Trabajo de Fin de Máster (TFM) orientado a la **monitorización, análisis y visualización en tiempo real de la red Ethereum Mainnet** mediante contenedores Docker y el stack ELK (Elasticsearch, Logstash y Kibana).

El sistema permite desplegar dashboards interactivos para supervisar el estado de la red blockchain, diferenciar y analizar la actividad de contratos inteligentes ERC-20 específicos (por ejemplo, *stablecoins*), validar la consistencia de los datos entre distintos proveedores RPC/API y generar alertas heurísticas explicables.

---

## Arquitectura y estructura del proyecto

La solución está compuesta por una arquitectura contenerizada que integra los siguientes componentes y archivos principales:

### Componentes del entorno
- **Elasticsearch:** Motor de búsqueda y almacenamiento de los índices de bloques, comparaciones, transferencias, alertas y telemetría (con certificados TLS y autenticación habilitada).
- **Logstash:** Pipeline de ingesta y procesamiento encargado de recibir los eventos del *poller* y enrutarlos hacia los índices correspondientes de Elasticsearch.
- **Kibana:** Interfaz web para la exploración de datos y visualización de los dashboards de monitorización.
- **Poller en Python:** Servicio encargado de consultar Ethereum Mainnet de forma incremental, cruzar datos entre Infura RPC y Etherscan API, extraer eventos ERC-20 `Transfer`, evaluar reglas heurísticas y mantener un *checkpoint* persistente.

### Estructura principal de archivos
- `docker-compose.yml`: Orquestación de todos los servicios (ELK + Poller) y volúmenes persistentes.
- `.env.example`: Plantilla de variables de entorno con credenciales, claves API y parámetros de configuración.
- `export.ndjson`: Archivo de objetos guardados de Kibana que contiene los **dashboards y visualizaciones ya diseñados** listos para importar.
- `poller/`: Código fuente en Python del recolector de datos, lógica de validación cruzada, ingesta ERC-20 y motor de alertas heurísticas.
- `logstash/` y `elasticsearch/`: Configuración de pipelines de Logstash, certificados TLS y ajustes de seguridad del stack.

---

## Requisitos previos

- **Docker** y **Docker Compose** instalados.
- Memoria RAM suficiente asignada a Docker (recomendado mínimo 4–6 GB para ejecutar Elastic Stack sin degradación).
- Claves de API válidas de **Infura** y **Etherscan**.

---

## Instalación y puesta en marcha

### 1. Configurar las variables de entorno
Copia la plantilla `.env.example` a un nuevo archivo `.env`:

```bash
cp .env.example .env
```

Edita el archivo `.env` y **sustituye todos los valores marcados como `changeme`** antes de arrancar el entorno. En concreto, debes configurar:
- Contraseñas de los servicios de Elastic Stack y clave de cifrado de Kibana.
- `INFURA_API_KEY` y `ETHERSCAN_API_KEY`.
- Parámetros de monitorización de contratos (`ERC20_*`) y umbrales de alertas (`ALERT_*`), si deseas personalizarlos.

> **Importante:** Nunca subas el archivo `.env` con tus contraseñas ni claves API reales a un repositorio público.

### 2. Levantar el entorno con Docker Compose
Comprueba que la configuración es válida y construye e inicia todos los contenedores:

```bash
docker compose config
docker compose up --build -d
```

Puedes verificar que los servicios están activos y revisar la ingesta en tiempo real con:

```bash
docker compose ps
docker compose logs -f poller
```

---

## Carga de dashboards en Kibana (`export.ndjson`)

Una vez que los servicios estén levantados:

1. Accede a Kibana en [http://localhost:5601](http://localhost:5601) e inicia sesión con las credenciales configuradas en `.env`.
2. Dirígete al menú lateral: **Stack Management → Saved Objects → Import**.
3. Selecciona el archivo **`export.ndjson`** incluido en el repositorio e impórtalo para cargar automáticamente los dashboards y visualizaciones del proyecto.
4. Verifica que existen los siguientes *Data Views* (usando `@timestamp` como campo temporal) o créalos si fuese necesario:
   - `blockchain-blocks-*`
   - `blockchain-comparisons-*`
   - `blockchain-transfers-*`
   - `blockchain-alerts-*`
   - `blockchain-pipeline-*`

---

## Funcionalidades principales

### Monitorización y diferenciación de contratos ERC-20
- `ERC20_ENABLED=true` habilita la ingesta incremental de logs mediante `eth_getLogs` filtrando por el evento estándar `Transfer(address,address,uint256)`.
- **Diferenciación por contrato:** La variable `ERC20_CONTRACTS` permite definir una lista separada por comas de direcciones de contratos inteligentes a monitorizar (por ejemplo, distintas *stablecoins*). Si se deja vacía, se consultan todos los eventos `Transfer` de cada bloque, lo cual genera un volumen elevado y consume rápidamente la cuota de la API; por ello se recomienda usar una *allowlist*.
- **Normalización de decimales:** `ERC20_DEFAULT_DECIMALS=18` actúa solo como valor por defecto. Para tokens con otros decimales, configúralos explícitamente en `ERC20_TOKEN_DECIMALS=0xDIRECCION:6,0xOTRA:18`. Los importes normalizados se almacenan como `double` y el valor entero exacto se conserva en `raw_value`.
- En el primer arranque, el *checkpoint* se inicializa cerca de la punta de la cadena (respetando `CONFIRMATIONS`), sin realizar *backfill* histórico, y a partir de ahí avanza bloque a bloque.

### Alertas
- Las transferencias se indexan en `blockchain-transfers-*` y las alertas generadas en `blockchain-alerts-*`.
- Reglas configurables desde `.env`:
  - `ALERT_LARGE_TRANSFER_THRESHOLD` (umbral en unidades normalizadas del token, no en USD).
  - `ALERT_ZERO_VALUE_ENABLED` (detección de transferencias con valor cero).
  - `ALERT_BURST_ENABLED`, `ALERT_BURST_COUNT` y `ALERT_BURST_WINDOW_SECONDS` (detección de ráfagas de actividad).
- Cada alerta registra las reglas activadas, los detalles observados y el campo `is_proof_of_fraud=false`, dejando constancia explícita de que se trata de **indicios para revisión manual y no de una prueba concluyente de fraude**.

---

## Consideraciones y advertencias técnicas

- **Etherscan API V2:** La validación cruzada utiliza `eth_getBlockByNumber`. La disponibilidad de métodos proxy depende del estado y plan de la API; si Etherscan devuelve `NOTOK`, el error queda registrado y nunca se genera una coincidencia falsa.
- **Límites de cuota:** `ETHERSCAN_RPS` e `INFURA_RPS` son limitadores conservadores configurables, pero no sustituyen las cuotas diarias ni las unidades de cómputo de cada proveedor.
- **Persistencia y reintentos:** Si la consulta de un bloque falla, el *checkpoint* no avanza y el bloque se reintenta en el siguiente ciclo. No obstante, el avance del *checkpoint* se produce cuando Logstash acepta el bloque (HTTP 202), lo que confirma la recepción en el *input* pero no la indexación final en Elasticsearch; en un entorno de producción estricto debería añadirse una cola durable.
- **Ventana de ráfagas en memoria:** La regla de ráfaga mantiene su estado en la memoria del proceso del *poller*, por lo que su ventana temporal se reinicia si el contenedor se detiene o reinicia.
- **Versionado del stack:** `STACK_VERSION` debe mantenerse fijada a una versión compatible con los plugins instalados; no actualices componentes de Elastic Stack de forma aislada.
