# Proyecto_T1_BDA

## Entorno Python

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

## Flujo de datos

**Activar el flujo constante de datos hacia Kafka**

```bash
python productor_waymo.py
```


## Comprobaciones

**Realizar comprobaciones**

```bash
python comprobar_waymo_db.py
```
