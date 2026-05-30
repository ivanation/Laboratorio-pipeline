# 🚀 Pipeline de Datos Resiliente: Junior vs. Senior (Arquitectura Medallón)

Este proyecto es un laboratorio interactivo diseñado para demostrar las diferencias prácticas entre el enfoque de un ingeniero de datos **Junior** y uno **Senior** al construir un pipeline de datos empresarial. 

A través de la simulación de problemas reales como caídas de APIs, inconsistencias en los datos (schema drift), transformaciones desordenadas y aislamiento de datos corruptos, el laboratorio ilustra cómo diseñar sistemas de datos altamente resilientes utilizando **DuckDB**, **dbt (Data Build Tool)** y un **Agente de Inteligencia Artificial** para el rescate automatizado de datos.

---

## 📚 Arquitectura del Pipeline (Medallón)

El flujo de datos sigue la **Arquitectura Medallón**, dividida en tres capas principales sobre un Data Warehouse local impulsado por **DuckDB** (`warehouse.duckdb`):

```mermaid
graph TD
    API[Mock Payments API] -->|Extracción & Retries| Bronze[(Capa Bronce: Raw)]
    Bronze -->|Data Contracts / Pydantic| Silver[(Capa Plata: Clean)]
    Bronze -->|Fallos de Calidad| DLQ[Dead Letter Queue]
    DLQ -->|AI Rescue Agent / LLM| Silver
    Silver -->|Transformaciones dbt / Tests| Gold[(Capa Oro: Marts)]
    Gold -->|Visualización| Dashboard[Plotly Dashboard]
```

1. **Capa Bronce (Raw):** Datos crudos extraídos directamente de la API simulada. Los campos se almacenan como texto para evitar fallos de ingesta inicial.
2. **Capa Plata (Clean):** Datos validados mediante **Contratos de Datos**. Los registros correctos se castean a sus tipos correspondientes y los corruptos se aíslan en una cola de descarte (**Dead Letter Queue - DLQ**).
3. **Capa Oro (Marts / Analytics):** Vistas y tablas agregadas listas para analítica y Business Intelligence (BI), modeladas y probadas automáticamente mediante **dbt**.

---

## 🛠️ Tecnologías Utilizadas

- **DuckDB**: Base de datos analítica integrada en memoria/archivo rápida y ligera.
- **dbt-duckdb**: Orquestación y pruebas de transformaciones SQL.
- **Pydantic (v2)**: Validación rigurosa de esquemas y tipos de datos.
- **Tenacity**: Estrategias de reintento exponencial y resiliencia para APIs.
- **OpenAI SDK / DeepSeek**: Agente inteligente que recupera registros corruptos con Function Calling.
- **Plotly**: Gráficos interactivos para visualización y analítica del negocio.
- **Jupyter Notebook**: Entorno interactivo paso a paso.

---

## 📂 Estructura del Proyecto

El repositorio está estructurado de la siguiente manera:

* [pipeline.ipynb](file:///d:/proyectos/api_pipeline/pipeline.ipynb): Notebook Jupyter principal interactivo que ejecuta todo el flujo del pipeline (Capa Bronce -> Plata -> Oro -> Agente de Rescate -> Visualización).
* [dbt_project/](file:///d:/proyectos/api_pipeline/dbt_project/): Directorio principal de dbt.
  * [dbt_project.yml](file:///d:/proyectos/api_pipeline/dbt_project/dbt_project.yml): Configuración del proyecto dbt.
  * [profiles.yml](file:///d:/proyectos/api_pipeline/dbt_project/profiles.yml): Perfil de conexión de dbt apuntando a `warehouse.duckdb`.
  * [models/](file:///d:/proyectos/api_pipeline/dbt_project/models/):
    * [marts_ventas_diarias.sql](file:///d:/proyectos/api_pipeline/dbt_project/models/marts_ventas_diarias.sql): Modelo dbt de la capa Oro que calcula transacciones y ventas agregadas por fecha.
    * [schema.yml](file:///d:/proyectos/api_pipeline/dbt_project/models/schema.yml): Pruebas de calidad y constraints sobre los modelos analíticos.
    * [sources.yml](file:///d:/proyectos/api_pipeline/dbt_project/models/sources.yml): Configuración y pruebas de restricciones sobre las fuentes origen (Capa Plata).
* [.env](file:///d:/proyectos/api_pipeline/.env): Configuración de credenciales del LLM (compatible con OpenAI/DeepSeek).
* [warehouse.duckdb](file:///d:/proyectos/api_pipeline/warehouse.duckdb): Archivo de la base de datos DuckDB.

---

## ⚔️ Junior vs. Senior: Comparativa Técnica

El proyecto evalúa la resiliencia en base a escenarios cotidianos de ingeniería de datos:

| Dimensión | Enfoque Junior | Enfoque Senior |
|---|---|---|
| **Ingesta desde API** | Llamadas directas y frágiles. Al primer error temporal (502 Bad Gateway / 429 Too Many Requests), el pipeline completo falla y se interrumpe. | Uso de **reintentos exponenciales** (`tenacity`) para tolerar fallas de red temporales y paginación controlada. |
| **Idempotencia** | Inserciones directas (`INSERT INTO`). Si el pipeline se ejecuta dos veces, los datos se duplican en la base de datos. | Uso de **Upsert** (`ON CONFLICT (id) DO UPDATE...`) para garantizar que reprocesar datos no genere duplicados. |
| **Calidad de Datos** | Casteo rígido de tipos en memoria (ej. `df.astype(float)`). Si un valor viene mal estructurado (ej. `'CIENTO_CINCUENTA'`), el pipeline explota. | Definición de **Contratos de Datos** con `Pydantic`. Los datos limpios fluyen a Plata, mientras que los corruptos son aislados de forma segura a una **DLQ** sin detener el proceso. |
| **Transformación SQL** | Consultas SQL monolíticas, kilométricas y difíciles de versionar o documentar en el código base. | Uso de **dbt (Data Build Tool)** para modularizar transformaciones, permitiendo documentar, versionar y testear el flujo. |
| **Pruebas de Calidad** | Validación visual rápida de los datos o nula comprobación de constraints básicas (como llaves únicas o nulos). | **Tests declarativos automáticos** en dbt (`unique`, `not_null`) integrados directamente en el ciclo de ejecución (`dbt test`). |
| **Resolución de Errores** | El desarrollador debe inspeccionar logs manualmente, descargar los descartes, editarlos a mano y subirlos a la base de datos (pérdida de horas). | **AI Rescue Agent**: Un Agente LLM lee de la DLQ, interpreta el texto inestructurado usando *Function Calling*, genera un JSON limpio e inyecta los datos de vuelta a la Capa Plata automáticamente. |

---

## 🚀 Cómo Empezar

### 1. Requisitos Previos

Asegúrate de tener instalado Python 3.10+ en tu entorno de desarrollo.

### 2. Instalar Dependencias

Instala los paquetes necesarios en tu entorno virtual:

```bash
pip install duckdb pandas pydantic tenacity openai plotly dbt-duckdb python-dotenv
```

### 3. Configurar Variables de Entorno

Crea o edita el archivo [.env](file:///d:/proyectos/api_pipeline/.env) en la raíz del proyecto para conectar con el proveedor de IA (compatible con DeepSeek o OpenAI):

```env
# Clave API para tu proveedor de LLM
OPENAI_API_KEY=tu_api_key_aqui

# URL base de la API (por defecto apunta a DeepSeek, cambiar si utilizas OpenAI)
OPENAI_BASE_URL=https://api.deepseek.com

# Nombre del modelo a utilizar
MODEL_NAME=deepseek-v4-flash
```

> [!NOTE]
> Puedes utilizar cualquier modelo compatible con la especificación de OpenAI que soporte **Tools / Function Calling**.

### 4. Ejecución del Laboratorio

1. Abre el archivo [pipeline.ipynb](file:///d:/proyectos/api_pipeline/pipeline.ipynb) en VS Code, Jupyter Lab o tu editor preferido.
2. Ejecuta secuencialmente cada celda.
3. Observa la salida de consola y compara cómo falla el enfoque Junior frente a la resiliencia del Senior.
4. Experimenta con el Agente de IA para ver cómo rescata transacciones complejas no estructuradas y actualiza el Dashboard interactivo de Plotly al final.

---

## 🔁 Integración Continua (CI/CD)

El proyecto incluye un flujo de trabajo de integración continua mediante **GitHub Actions** configurado en [.github/workflows/ci.yml](file:///d:/proyectos/api_pipeline/.github/workflows/ci.yml).

Este flujo automatiza las siguientes tareas en cada `push` o `pull_request` hacia las ramas principales (`main`, `master`):
1. Configura un runner de Ubuntu limpio.
2. Instala Python 3.10.
3. Instala todas las dependencias listadas en [requirements.txt](file:///d:/proyectos/api_pipeline/requirements.txt).
4. Ejecuta el script de producción [run_pipeline.py](file:///d:/proyectos/api_pipeline/run_pipeline.py), el cual:
   - Ingesta registros desde la API simulada tolerando fallos intermitentes.
   - Valida datos de entrada y aísla registros anómalos a una DLQ.
   - Ejecuta las transformaciones SQL compilando los modelos de **dbt** (`dbt run`).
   - Verifica la calidad del Warehouse ejecutando aserciones declarativas (`dbt test`).
   - Rescata datos de la DLQ usando el Agente IA (si las claves están presentes) o el simulador de contingencia.

### Configuración del Secreto del LLM en GitHub

Si deseas que el flujo de CI/CD ejecute el Agente de IA real utilizando el modelo de lenguaje configurado (ej. DeepSeek), debes configurar los secretos en tu repositorio de GitHub:

1. Ve a tu repositorio en GitHub.
2. Navega a **Settings** > **Secrets and variables** > **Actions**.
3. Haz clic en **New repository secret** y añade las siguientes claves:
   - `OPENAI_API_KEY`: Tu clave de la API (ej. de DeepSeek u OpenAI).
   - `OPENAI_BASE_URL` *(Opcional)*: URL base de la API (ej. `https://api.deepseek.com`).
   - `MODEL_NAME` *(Opcional)*: Nombre del modelo (ej. `deepseek-v4-flash`).


