# Proyecto_T1_BDA · Apache NiFi — Pipeline de eventos con Kafka y PostgreSQL

Flujo de ingesta de mensajes JSON desde **Apache Kafka** con **Apache NiFi**, validación contra esquema, enrutado por atributos y persistencia en **PostgreSQL**.

> [!IMPORTANT]
> La guía es secuencial: sigue los pasos **en orden** y no te saltes ninguno (servicios, relaciones y *terminate* incluidos), o el flujo no funcionará.

---

## Índice

1. [Preparar el entorno](#1--preparar-el-entorno)
   - [Entorno Python](#entorno-python)
2. [Crear el flujo manualmente (paso a paso)](#2--crear-el-flujo-manualmente-paso-a-paso)
   - [2.0 Crear el Process Group](#20-crear-el-process-group)
   - [2.1 Esquema del flujo](#21-esquema-del-flujo)
   - [2.2 ConsumeKafka](#22-consumekafka)
   - [2.3 ValidateJson](#23-validatejson)
   - [2.4 PutFile (errores)](#24-putfile-errores)
   - [2.5 RouteOnAttribute](#25-routeonattribute)
   - [2.6 PutDatabaseRecord (PostgreSQL)](#26-putdatabaserecord-postgresql)
3. [Crear el flujo importando el JSON](#3--crear-el-flujo-importando-el-json)
4. [Ejecutar el productor de eventos (Python)](#4--ejecutar-el-productor-de-eventos-python)
5. [Comprobaciones](#5--comprobaciones)
6. [Acceso a servicios (credenciales)](#6--acceso-a-servicios-credenciales)
7. [Parar el Docker y limpiar volúmenes](#7--parar-el-docker-y-limpiar-volúmenes)

---

## 1 · Preparar el entorno

Levanta los contenedores:

```bash
docker compose up -d
```

### Entorno Python

Desde la raíz del proyecto, prepara el entorno virtual e instala las dependencias:

```bash
# Crear el entorno virtual
python3 -m venv venv

# Activarlo (Linux/macOS)
source venv/bin/activate

# Actualizar pip e instalar dependencias
python -m pip install --upgrade pip
pip install -r requirements.txt
```

---

## 2 · Crear el flujo manualmente (paso a paso)

> [!TIP]
> Si prefieres no montarlo a mano, salta a [3 · Crear el flujo importando el JSON](#3--crear-el-flujo-importando-el-json).

### Recetas que se repiten en toda la guía

**Añadir un procesador**
1. Arrastra un procesador al canvas.
2. Selecciona el tipo indicado en cada paso.
3. Doble clic sobre el procesador para abrir su configuración.
4. Rellena las propiedades indicadas.

**Crear una relación (flecha) entre procesadores**
1. Pasa el ratón sobre el procesador origen: aparece una **flecha en el centro**.
2. Mantenla pulsada y arrástrala hasta el procesador destino.
3. Marca en el diálogo las relaciones indicadas.

**Crear un Controller Service desde un procesador**
1. En la propiedad correspondiente, pulsa los **tres puntos** → *Create new service* (o *Go to service*).
2. Entra en su configuración y rellena las propiedades.
3. **Verifica** y **activa** (*Enable*) el servicio.
4. Vuelve al procesador.

**Relationships → terminate**: en la pestaña *Relationships* del procesador, marca *Terminate* en las relaciones indicadas.

---

### 2.0 Crear el Process Group

En el canvas principal de NiFi:

1. Arrastra un **Process Group** al canvas.
2. Ponle el nombre:
   ```text
   proyecto
   ```
3. Entra dentro haciendo **doble clic**.

### 2.1 Esquema del flujo

Dentro del Process Group hay que crear esta estructura:

```mermaid
flowchart LR
    A[ConsumeKafka] -->|success| B{ValidateJson}
    
    B -->|failure, invalid| C[PutFile]
    B -->|valid| D[RouteOnAttribute]
    
    D -->|payments, requests, safety, status, telemetry| E[PutDatabaseRecord]

    style A fill:#2b3137,stroke:#58a6ff,color:#fff
    style B fill:#2b3137,stroke:#d29922,color:#fff
    style C fill:#2b3137,stroke:#f85149,color:#fff
    style D fill:#2b3137,stroke:#a371f7,color:#fff
    style E fill:#2b3137,stroke:#3fb950,color:#fff
```

**Resumen de relaciones a crear**

| # | Origen | Destino | Relaciones a marcar |
| :-: | --- | --- | --- |
| 1 | `ConsumeKafka` | `ValidateJson` | `success` |
| 2 | `ValidateJson` | `PutFile` | `failure`, `invalid` |
| 3 | `ValidateJson` | `RouteOnAttribute` | `valid` |
| 4 | `RouteOnAttribute` | `PutDatabaseRecord` | `payments`, `requests`, `safety`, `status`, `telemetry` |

---

### 2.2 ConsumeKafka

**Tipo de procesador:** `ConsumeKafka`

| Property | Value |
| --- | --- |
| Kafka Connection Service | `Kafka3ConnectionService` |
| Topic Name(s) | `payments,ride-requests,safety-events,ride-status,vehicle-telemetry` |
| Topic Format | `names` |
| Group ID | `nifi-consumer-group` |
| Offset Reset | `earliest` |
| Message Demarcator | *(vacío)* |

> [!NOTE]
> `Kafka3ConnectionService` es un **servicio que hay que crear**. Desde la propia tabla de propiedades, en los **tres puntos** se puede crear el servicio (ver [receta](#recetas-que-se-repiten-en-toda-la-guía)).

#### Servicio · `Kafka3ConnectionService`

| Property | Value |
| --- | --- |
| Bootstrap Servers | `kafka-1:19092,kafka-2:19092,kafka-3:19092` |
| Security Protocol | `PLAINTEXT` |
| Transaction Isolation Level | `Read Committed` |

**Verifica y activa** el servicio, después vuelve al procesador.

---

### 2.3 ValidateJson

**Tipo de procesador:** `ValidateJson`

| Property | Value |
| --- | --- |
| Schema Access Strategy | `JSON Schema Property` |
| JSON Schema | *(pega el esquema del bloque inferior)* |
| JSON Schema Version | `Draft 2020-12` |
| Max String Length | `20 MB` |

**Valor de `JSON Schema`:**

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "additionalProperties": true
}
```

**Relación a crear**

- `ConsumeKafka` → `ValidateJson` · relación: **`success`**

---

### 2.4 PutFile (errores)

**Tipo de procesador:** `PutFile`

| Property | Value |
| --- | --- |
| Directory | `/opt/nifi/errores` |
| Conflict Resolution Strategy | `replace` |
| Create Missing Directories | `true` |

**Relationships → terminate**

- [x] `failure`
- [x] `success`

**Relación a crear**

- `ValidateJson` → `PutFile` · relaciones: **`failure`** e **`invalid`**

---

### 2.5 RouteOnAttribute

**Tipo de procesador:** `RouteOnAttribute`

*Propiedades fijas:*

| Property | Value |
| --- | --- |
| Routing Strategy | `Route to Property name` |

*Propiedades dinámicas (rutas personalizadas, botón **+**):*

| Property | Value |
| --- | --- |
| `payments` | `${kafka.topic:equals('payments')}` |
| `requests` | `${kafka.topic:equals('ride-requests')}` |
| `safety` | `${kafka.topic:equals('safety-events')}` |
| `status` | `${kafka.topic:equals('ride-status')}` |
| `telemetry` | `${kafka.topic:equals('vehicle-telemetry')}` |

**Relationships → terminate**

- [x] `unmatched`

**Relación a crear**

- `ValidateJson` → `RouteOnAttribute` · relación: **`valid`**

---

### 2.6 PutDatabaseRecord (PostgreSQL)

**Tipo de procesador:** `PutDatabaseRecord`

| Property | Value |
| --- | --- |
| Record Reader | `JsonTreeReader` |
| Database Type | `PostgreSQL` |
| Statement Type | `INSERT` |
| Database Connection Pooling Service | `DBCPConnectionPool` |
| Database Name | `proyecto` |
| Schema Name | `public` |
| Table Name | `${RouteOnAttribute.Route:replace('requests','ride_requests'):replace('status','ride_status'):replace('telemetry','vehicle_telemetry'):replace('safety','safety_events'):replace('payments','payments')}` |

**Relationships → terminate**

- [x] `failure`
- [x] `retry`
- [x] `success`

> [!NOTE]
> `JsonTreeReader` y `DBCPConnectionPool` son **servicios que hay que crear**. Desde la propia tabla de propiedades, en los **tres puntos** de cada una, se puede crear el servicio (ver [receta](#recetas-que-se-repiten-en-toda-la-guía)).

#### Servicio 1 · `JsonTreeReader`

Tres puntos → *Go to service*. Configuración:

| Property | Value |
| --- | --- |
| Schema Access Strategy | `Infer Schema` |
| Starting Field Strategy | `Root Node` |
| Max String Length | `20 MB` |
| Allow Comments | `false` |

**Verifica y activa** el servicio, después vuelve al procesador.

#### Servicio 2 · `DBCPConnectionPool`

Se crea de la misma forma. Propiedades:

| Property | Value |
| --- | --- |
| Database Connection URL | `jdbc:postgresql://postgres:5432/proyecto` |
| Database Driver Class Name | `org.postgresql.Driver` |
| Database Driver Location(s) | `/opt/nifi/drivers/postgresql-42.7.8.jar` |
| Database User | `admin` |
| Password | `postgres123` |
| Validation query | `SELECT 1` |

**Verifica y activa** el servicio, después vuelve al procesador.

#### Relación a crear

Una vez terminada la configuración de `PutDatabaseRecord`:

- `RouteOnAttribute` → `PutDatabaseRecord` · relaciones: **`payments`**, **`requests`**, **`safety`**, **`status`** y **`telemetry`**

Con esto queda terminado el flujo completo.

---

## 3 · Crear el flujo importando el JSON

> Alternativa rápida al apartado 2: importa el flujo ya construido y solo configura las credenciales.

### 3.1 Importar el Process Group

En el canvas principal de NiFi:

1. Arrastra un **Process Group** al canvas.
2. En lugar de escribir un nombre, haz **doble clic en la casilla de nombre** y, en el explorador de archivos, selecciona **`proyecto.json`** (incluido en este repositorio).

### 3.2 Configurar las credenciales de los servicios

Para que funcione hay que editar los servicios externos y colocar las credenciales.

**Clic derecho en el Process Group → Controller Services**, y en cada servicio:

| Servicio | Qué hacer |
| --- | --- |
| `Kafka3ConnectionService` | Se activa **sin cambios** (no requiere credenciales). |
| `JsonTreeReader` | Se activa **sin cambios** (no requiere credenciales). |
| `DBCPConnectionPool` | Poner la contraseña de Postgres (ver abajo). Después activar. |

**`DBCPConnectionPool`**

| Property | Value |
| --- | --- |
| Password | `postgres123` |

### 3.3 Arrancar el flujo

1. Vuelve a **NiFi Flow**: ya no debería haber ningún aviso.
2. Activa el flujo: **clic derecho → Start**.

---

## 4 · Ejecutar el productor de eventos (Python)

Con el flujo **activado y funcionando** (y el entorno virtual `venv` activado), lanza el script que publica los mensajes JSON en los topics de Kafka, que Apache NiFi irá consumiendo sobre la marcha:

```bash
python productor_waymo.py
```

Para detener la ejecución: `Ctrl + C`

---

## 5 · Comprobaciones

Con el entorno virtual activado, ejecuta el script de verificación sobre la base de datos:

```bash
python comprobar_waymo_db.py
```

---

## 6 · Acceso a servicios (credenciales)

### PostgreSQL

| Campo | Valor |
| --- | --- |
| Base de datos | `proyecto` |
| Usuario | `admin` |
| Contraseña | `postgres123` |

### Apache NiFi

| Campo | Valor |
| --- | --- |
| URL | `https://localhost:8443/nifi` |
| Usuario | `admin` |
| Contraseña | `SuperPassword12345` |

### Apache Kafka UI

| Campo | Valor |
| --- | --- |
| URL | `http://localhost:8080` |

---

## 7 · Parar el Docker y limpiar volúmenes

```bash
docker compose down -v
```